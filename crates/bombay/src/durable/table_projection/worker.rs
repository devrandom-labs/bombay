//! Plans the table rows of one [`TableProjector`].

use core::future::Future;
use core::num::{NonZeroU32, NonZeroUsize};
use core::pin::Pin;
use core::time::Duration;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use mnesis_store::table::TableBatchBuildError;
use mnesis_store::{PersistedEnvelope, Store, StreamKey};

use super::{
    DeclaredTableChannel, DeclaredTableSpec, PreRebuildMask, ProjectionTables,
    TableProjectionBackend, TableProjectionCodec, TableProjectionHosting, TableProjectionOwner,
    TableProjector,
};
use crate::durable::follow::Setback;
use crate::durable::projection::worker::ProjectionFailure;
use crate::durable::projection::{CheckpointId, StreamSelection};
use crate::durable::projection_sink::{
    LoadedCursor, ProjectedEvent, SinkRef, accepts_stream_event, decode_stream_event, sink_panicked,
};
use crate::durable::table_follower::{
    ConflictAnswer, FollowedTables, PlannedBatch, PlannedSlice, TableFollower, TablePlan,
};

const MAX_UNCHANGED_CONFLICT_RETRIES: u32 = 8;

#[derive(Debug, thiserror::Error)]
#[error("table changeset contained mutations for an undeclared state table")]
struct UndeclaredTableInChangeset;

#[derive(Debug, thiserror::Error)]
#[error("a table projector was asked to plan no events")]
struct NoEventsToPlan;

/// The plan of one [`TableProjector`].
pub(crate) struct ProjectorPlan<P, Codec> {
    projector: P,
    codec: Arc<Codec>,
    streams: StreamSelection,
    channels: Vec<DeclaredTableChannel>,
}

enum SliceFailure {
    /// The rows of these events do not fit one batch.
    Unbuildable(TableBatchBuildError),
    Setback(Setback),
}

impl From<Setback> for SliceFailure {
    fn from(setback: Setback) -> Self {
        Self::Setback(setback)
    }
}

impl<P: TableProjector, Codec: TableProjectionCodec<P>> ProjectorPlan<P, Codec> {
    async fn build(
        &self,
        events: &[ProjectedEvent<P::Event>],
        mask: PreRebuildMask,
    ) -> Result<Vec<PlannedBatch>, SliceFailure> {
        let view = ProjectionTables::<P::Tables>::new(&self.channels, mask);
        let planned = AssertUnwindSafe(self.projector.plan_batch(&view, events))
            .catch_unwind()
            .await
            .map_err(|payload| Setback::from(sink_panicked(&*payload)))?;
        if let Some(setback) = view.into_interruption() {
            return Err(setback.into());
        }
        let changes =
            planned.map_err(|cause| Setback::from(ProjectionFailure::read_side(cause)))?;
        let mut batches = Vec::new();
        for (position, slot) in changes.into_slots().enumerate() {
            let Some(builder) =
                slot.filter(|slot| slot.conditions_len() > 0 || slot.mutations_len() > 0)
            else {
                continue;
            };
            let Some(channel) = self.channels.get(position) else {
                let undeclared = ProjectionFailure::read_side(UndeclaredTableInChangeset);
                return Err(Setback::from(undeclared).into());
            };
            batches.push(PlannedBatch {
                table: channel.route.table().clone(),
                batch: builder.build().map_err(SliceFailure::Unbuildable)?,
            });
        }
        Ok(batches)
    }
}

impl<P: TableProjector, Codec: TableProjectionCodec<P>> TablePlan for ProjectorPlan<P, Codec> {
    type Staged = ProjectedEvent<P::Event>;

    const SKIPPED_LIMIT: Duration = Duration::from_secs(1);

    fn stage(
        &self,
        stream: StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<Option<Self::Staged>, ProjectionFailure> {
        if !accepts_stream_event(&self.streams, &stream, envelope, |stream, event_type| {
            self.projector.accepts(stream, event_type)
        })? {
            return Ok(None);
        }
        let event = decode_stream_event::<P::Event, Codec>(&self.codec, envelope)?;
        Ok(Some(ProjectedEvent {
            stream,
            version: envelope.version(),
            event_type: Box::from(envelope.event_type()),
            event,
        }))
    }

    async fn plan(
        &self,
        events: &[Self::Staged],
        mask: PreRebuildMask,
    ) -> Result<PlannedSlice, Setback> {
        let mut slice = events;
        loop {
            let unbuildable = match self.build(slice, mask).await {
                Ok(batches) => {
                    let events = NonZeroUsize::new(slice.len())
                        .ok_or_else(|| ProjectionFailure::read_side(NoEventsToPlan))?;
                    return Ok(PlannedSlice { events, batches });
                }
                Err(SliceFailure::Setback(setback)) => return Err(setback),
                Err(SliceFailure::Unbuildable(cause)) => cause,
            };
            // Fewer events carry fewer conditions and mutations, and cannot name
            // one key in two events. A single event has nothing left to give.
            if slice.len() <= 1 {
                return Err(ProjectionFailure::read_side(unbuildable).into());
            }
            let (half, _) = slice.split_at(slice.len() / 2);
            slice = half;
        }
    }

    fn after_conflict(&self, conflicts: NonZeroU32) -> ConflictAnswer {
        if conflicts.get() > MAX_UNCHANGED_CONFLICT_RETRIES {
            ConflictAnswer::GiveUp
        } else {
            ConflictAnswer::Replan(Duration::ZERO)
        }
    }
}

/// The follower of one [`TableProjector`].
pub(crate) type TableProjectionWorker<P, Backend, Codec> =
    TableFollower<ProjectorPlan<P, Codec>, Backend>;

impl<P, Backend, Codec> TableFollower<ProjectorPlan<P, Codec>, Backend>
where
    P: TableProjector,
    Backend: TableProjectionBackend,
    Codec: TableProjectionCodec<P>,
{
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        store: Store<Backend>,
        codec: Arc<Codec>,
        hosting: TableProjectionHosting<P>,
        checkpoint: CheckpointId,
        streams: StreamSelection,
        channels: Vec<DeclaredTableChannel>,
        stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, ProjectionFailure> {
        let derived = channels
            .iter()
            .map(|channel| DeclaredTableSpec {
                schema_name: channel.schema_name,
                key: channel.route.table().clone(),
            })
            .collect();
        let followed = FollowedTables {
            store,
            plan: ProjectorPlan {
                projector: hosting.projector,
                codec,
                streams,
                channels,
            },
            checkpoint,
            derived,
            schema_version: hosting.schema_version,
            schema_policy: hosting.schema_policy,
        };
        match hosting.owner {
            // The checkpoint is the elected replica's, so it is read with the election.
            TableProjectionOwner::ClusterLease { .. } => {
                Ok(Some(Self::resume(followed, LoadedCursor::unread())))
            }
            TableProjectionOwner::SharedSingleCheckpoint
            | TableProjectionOwner::ReplicaScoped(_) => Self::open_tables(followed, stop).await,
        }
    }

    pub(crate) fn reader(&self) -> SinkRef<P::Tables> {
        self.sink_ref()
    }
}
