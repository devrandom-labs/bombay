//! Verified full-stream hydration using the original Mnesis envelopes.
//! Writer startup will call this after the guarded inbox grants authority.

use core::borrow::Borrow;
use core::pin::pin;

use futures_util::TryStreamExt;
use mnesis::{Aggregate, AggregateRoot, EventOf, KernelError, Version};
use mnesis_store::envelope::ForDecodeError;
#[cfg(test)]
use mnesis_store::inbox::{CommandInbox, CommandKey, CommandLookup};
use mnesis_store::{
    Decode, EventMorsel, PersistedEnvelope, RawEventStore, SchemaVersion, Store, StreamKey,
};

use crate::entity::Scans;

use super::Model;

type CodecError<Family, const EXTRA: usize> = <<Family as Model<EXTRA>>::Codec as Decode<
    EventOf<<Family as Model<EXTRA>>::Aggregate>,
>>::Error;

pub(super) type EventError<Family, const EXTRA: usize> = IncompatibleEvent<
    <Family as Model<EXTRA>>::VerifyError,
    <Family as Model<EXTRA>>::UpcastError,
    CodecError<Family, EXTRA>,
>;
type ReplayResult<Backend, Family, const EXTRA: usize> = Result<
    AggregateRoot<<Family as Model<EXTRA>>::Aggregate>,
    ReplayError<<Backend as RawEventStore>::Error, EventError<Family, EXTRA>>,
>;

/// A failed event and its original persisted envelope.
pub struct Quarantine<Cause> {
    original: PersistedEnvelope,
    target: SchemaVersion,
    cause: Cause,
}

impl<Cause> Quarantine<Cause> {
    #[must_use]
    pub const fn original(&self) -> &PersistedEnvelope {
        &self.original
    }

    #[must_use]
    pub const fn target(&self) -> SchemaVersion {
        self.target
    }

    #[must_use]
    pub const fn cause(&self) -> &Cause {
        &self.cause
    }
}

/// Exact stage and evidence of a replay rejection.
#[derive(Debug)]
pub enum IncompatibleEvent<VerifyError, UpcastError, DecodeError> {
    Verification(VerifyError),
    FutureSchema,
    Upcast(UpcastError),
    WrongTarget {
        expected: SchemaVersion,
        actual: SchemaVersion,
    },
    TransformedEnvelope(ForDecodeError),
    Decode(DecodeError),
    Replay(KernelError),
}

pub enum ReplayError<StoreError, Cause> {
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

/// Replay into a private root. The caller can install a writer only after this returns.
pub(super) async fn replay<Backend, Family, const EXTRA: usize>(
    store: &Store<Backend>,
    model: &Family,
    id: <Family::Aggregate as Aggregate>::Id,
    stream: &StreamKey,
    scans: &Scans,
) -> ReplayResult<Backend, Family, EXTRA>
where
    Backend: RawEventStore,
    Family: Model<EXTRA>,
{
    let _permit = scans.acquire().await;
    let result = read(store, model, id, stream).await;
    if result.is_err() {
        scans.failed();
    }
    result
}

pub(super) async fn read<Backend, Family, const EXTRA: usize>(
    store: &Store<Backend>,
    model: &Family,
    id: <Family::Aggregate as Aggregate>::Id,
    stream: &StreamKey,
) -> ReplayResult<Backend, Family, EXTRA>
where
    Backend: RawEventStore,
    Family: Model<EXTRA>,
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
        let mut target = model.event_schema(original.event_type());
        if let Err(cause) = apply(model, &mut root, &original, &mut target) {
            return Err(ReplayError::Quarantined(Quarantine {
                original,
                target,
                cause,
            }));
        }
    }
    Ok(root)
}

fn apply<Family, const EXTRA: usize>(
    model: &Family,
    root: &mut AggregateRoot<Family::Aggregate>,
    original: &PersistedEnvelope,
    target: &mut SchemaVersion,
) -> Result<(), EventError<Family, EXTRA>>
where
    Family: Model<EXTRA>,
{
    model
        .verify(original)
        .map_err(IncompatibleEvent::Verification)?;
    if original.schema_version() > target.get() {
        return Err(IncompatibleEvent::FutureSchema);
    }
    let event = EventMorsel::borrowed(
        original.event_type(),
        original.schema_version_value(),
        original.payload(),
    );
    let transformed = model.upcast(event).map_err(IncompatibleEvent::Upcast)?;
    let event_type = transformed.event_type();
    if event_type != original.event_type() {
        *target = model.event_schema(event_type);
    }
    let actual = transformed.schema_version();
    let expected = *target;
    if actual != expected {
        return Err(IncompatibleEvent::WrongTarget { expected, actual });
    }
    let decoded_from = original
        .for_transformed_decode(event_type, actual, transformed.payload())
        .map_err(IncompatibleEvent::TransformedEnvelope)?;
    let decoded = model
        .codec()
        .decode(&decoded_from)
        .map_err(IncompatibleEvent::Decode)?;
    root.replay(original.version(), decoded.borrow())
        .map_err(IncompatibleEvent::Replay)
}
