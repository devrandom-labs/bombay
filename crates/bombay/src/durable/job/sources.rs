//! The committed events a queue derives its jobs from.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};

use mnesis::{DomainEvent, EventOf};
use mnesis_store::{OwningCodec, PersistedEnvelope, StreamKey};

use super::super::mnesis_port::Streams;
use super::super::namespace::StreamAddressing;
use super::super::projection::worker::ProjectionFailure;
use super::super::projection::{StreamSelection, family_partition};
use super::super::projection_sink::{
    ProjectedEvent, accepts_stream_event, decode_stream_event, sink_panicked,
};
use super::super::{Hosted, ProtocolName};
use super::JobChange;
use crate::ports::job::JobQueueSchema;

/// Derives jobs from the committed events of one aggregate family.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot feed the job queue `{Q}`",
    label = "implement `JobSource<{Q}>` for this type"
)]
pub trait JobSource<Q: JobQueueSchema>: Send + Sync + 'static {
    type Event: DomainEvent;

    /// Fast filter on `(stream, event type)`. An event it refuses is not decoded.
    fn accepts(&self, _stream: &StreamKey, _event_type: &str) -> bool {
        true
    }

    /// The changes `event` asks of the queue, in order.
    ///
    /// It must be pure: the same event yields the same changes in the same order on every
    /// call, because it runs again for any event whose changes were not committed.
    fn changes(
        &self,
        event: &ProjectedEvent<Self::Event>,
    ) -> impl IntoIterator<Item = JobChange<Q>>;
}

/// Where a source finds the streams of its aggregate.
#[derive(Clone, Debug)]
pub(super) enum FedStreams {
    /// The partition a hosted family writes.
    Hosted(StreamAddressing),
    /// The partition of a saga's family, which is hosted after the queue it feeds.
    Family(ProtocolName),
}

/// One source of a queue: `Source` reads the events of aggregate `A`.
///
/// Built by [`JobQueueHosting::fed_by`](super::JobQueueHosting::fed_by); it appears only in
/// the type of a configured hosting.
pub struct FedBy<A, Source> {
    streams: FedStreams,
    source: Source,
    aggregate: PhantomData<fn() -> A>,
}

impl<A, Source> FedBy<A, Source> {
    pub(super) const fn new(streams: FedStreams, source: Source) -> Self {
        Self {
            streams,
            source,
            aggregate: PhantomData,
        }
    }
}

impl<A, Source> fmt::Debug for FedBy<A, Source> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FedBy")
            .field("aggregate", &type_name::<A>())
            .field("streams", &self.streams)
            .finish_non_exhaustive()
    }
}

/// One stored event and the codec that reads it.
pub(crate) struct LoggedEvent<'log, Codec> {
    pub(crate) codec: &'log Codec,
    pub(crate) stream: &'log StreamKey,
    pub(crate) envelope: &'log PersistedEnvelope,
}

/// The sources of one queue as a type-level list, the latest first.
pub(crate) trait JobSources<Q: JobQueueSchema, Codec>: Send + Sync + 'static {
    /// The partition of the log each source reads, in list order.
    fn partitions<Authority>(&self, streams: &Streams<Authority>) -> Vec<StreamAddressing>;

    /// The changes the source at `position` of the list derives from `event`.
    fn changes(
        &self,
        position: usize,
        event: &LoggedEvent<'_, Codec>,
    ) -> Result<Vec<JobChange<Q>>, ProjectionFailure>;
}

impl<Q: JobQueueSchema, Codec> JobSources<Q, Codec> for () {
    fn partitions<Authority>(&self, _streams: &Streams<Authority>) -> Vec<StreamAddressing> {
        Vec::new()
    }

    fn changes(
        &self,
        _position: usize,
        _event: &LoggedEvent<'_, Codec>,
    ) -> Result<Vec<JobChange<Q>>, ProjectionFailure> {
        Ok(Vec::new())
    }
}

impl<Q, Codec, A, Source, Rest> JobSources<Q, Codec> for (FedBy<A, Source>, Rest)
where
    Q: JobQueueSchema,
    A: Hosted,
    Source: JobSource<Q, Event = EventOf<A>>,
    Codec: OwningCodec<EventOf<A>>,
    Rest: JobSources<Q, Codec>,
{
    fn partitions<Authority>(&self, streams: &Streams<Authority>) -> Vec<StreamAddressing> {
        let own = match &self.0.streams {
            FedStreams::Hosted(addressing) => addressing.clone(),
            FedStreams::Family(family) => family_partition(streams, family),
        };
        let mut partitions = vec![own];
        partitions.extend(self.1.partitions(streams));
        partitions
    }

    fn changes(
        &self,
        position: usize,
        event: &LoggedEvent<'_, Codec>,
    ) -> Result<Vec<JobChange<Q>>, ProjectionFailure> {
        if let Some(rest) = position.checked_sub(1) {
            return self.1.changes(rest, event);
        }
        let LoggedEvent {
            codec,
            stream,
            envelope,
        } = *event;
        let source = &self.0.source;
        // The caller matched the stream to this source already.
        if !accepts_stream_event(&StreamSelection::Every, stream, envelope, |stream, kind| {
            source.accepts(stream, kind)
        })? {
            return Ok(Vec::new());
        }
        let projected = ProjectedEvent {
            stream: stream.clone(),
            version: envelope.version(),
            event_type: Box::from(envelope.event_type()),
            event: decode_stream_event::<EventOf<A>, Codec>(codec, envelope)?,
        };
        catch_unwind(AssertUnwindSafe(|| {
            source.changes(&projected).into_iter().collect()
        }))
        .map_err(|payload| sink_panicked(&*payload))
    }
}
