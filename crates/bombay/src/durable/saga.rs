//! Sagas: event-sourced processes that react to upstream events exactly once
//! ([`OpenApp::saga`](crate::OpenApp::saga)).
//!
//! A `mnesis::Saga` is hosted as one Entity family. A checkpointed cursor follows the
//! store's `$all` log and turns each upstream event into one command of the saga
//! instance it correlates to. The command's receipt is keyed by the upstream event, so
//! a replayed event is answered from the store's record instead of being decided twice.
//! The commands the saga asks for are derived from its own committed events and run as
//! jobs of a [`JobQueue`](super::JobQueue).

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use std::sync::{Arc, OnceLock};

use mnesis::{Aggregate, EventOf, Saga, Version};
use mnesis_store::checkpoint::CheckpointStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::state::SnapshotStore;
use mnesis_store::table::{AtomicProjectionStore, StateTableStore};
use mnesis_store::{AllWatermarkStore, RawEventStore, StreamKey, WakeSource};

use crate::local::snapshot::SnapshotReader;
use crate::ports::job::JobQueueSchema;

use super::Hosted;
use super::aggregate::ReadOnlyEntityRef;
use super::entities::ReadOnlyEntities;
use super::error_cause::SharedError;
use super::job::{JobChange, JobDraft, JobSource};
use super::projection_sink::ProjectedEvent;

pub use hosting::{NoQueue, SagaHosting, SagaReactionArm};

pub(crate) mod cursor;
pub(crate) mod hosting;
pub(crate) mod reaction;
pub(crate) mod worker;

/// A store backend that hosts aggregates, state tables, projections, sinks and sagas alike.
///
/// Implemented for every such backend; it is a bound, not something to implement. Name
/// it where a library is generic over the application's store.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot host durable Bombay components",
    label = "expected a `PolicyInbox` backend with `WakeSource`, `AllWatermarkStore`, `SnapshotStore`, `CheckpointStore`, `StateTableStore` and `AtomicProjectionStore`"
)]
pub trait DurableStoreBackend:
    PolicyInbox
    + RawEventStore<AllStream: Unpin>
    + AllWatermarkStore
    + WakeSource
    + SnapshotStore<Vec<u8>, Version>
    + CheckpointStore<Vec<u8>, <Self as RawEventStore>::AllPosition>
    + StateTableStore<
        Error = <Self as CheckpointStore<Vec<u8>, <Self as RawEventStore>::AllPosition>>::Error,
    > + AtomicProjectionStore<<Self as RawEventStore>::AllPosition>
    + 'static
{
}

impl<Backend> DurableStoreBackend for Backend where
    Backend:
        PolicyInbox
            + RawEventStore<AllStream: Unpin>
            + AllWatermarkStore
            + WakeSource
            + SnapshotStore<Vec<u8>, Version>
            + CheckpointStore<Vec<u8>, <Backend as RawEventStore>::AllPosition>
            + StateTableStore<
                Error = <Backend as CheckpointStore<
                    Vec<u8>,
                    <Backend as RawEventStore>::AllPosition,
                >>::Error,
            > + AtomicProjectionStore<<Backend as RawEventStore>::AllPosition>
            + 'static
{
}

/// Turns each command a saga asks for into a job of the queue `Q`.
///
/// It runs again for any event whose job was not committed, so the job must depend on
/// `command` alone.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot turn the commands of saga `{S}` into jobs of `{Q}`",
    note = "implement `SagaRouter<{S}, {Q}>` for it"
)]
pub trait SagaRouter<S: Saga, Q: JobQueueSchema>: Send + Sync + 'static {
    fn route(&self, command: S::Command) -> JobDraft<Q>;
}

/// Runs every command as soon as it is committed, as a job whose payload is
/// [`From`] the command. The router of [`SagaHosting::on_queue`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PayloadRouter;

impl<S, Q> SagaRouter<S, Q> for PayloadRouter
where
    S: Saga,
    Q: JobQueueSchema<Payload: From<S::Command>>,
{
    fn route(&self, command: S::Command) -> JobDraft<Q> {
        JobDraft::new(command.into())
    }
}

/// The commands of saga `S`, read from its own committed events.
///
/// Built by [`SagaHosting::on_queue`]; it appears only in the type of a configured
/// [`SagaHosting`].
pub struct SagaJobs<S, Router> {
    router: Router,
    saga: PhantomData<fn() -> S>,
}

impl<S, Router> SagaJobs<S, Router> {
    const fn new(router: Router) -> Self {
        Self {
            router,
            saga: PhantomData,
        }
    }
}

impl<S, Q, Router> JobSource<Q> for SagaJobs<S, Router>
where
    S: Saga + Hosted,
    Q: JobQueueSchema,
    Router: SagaRouter<S, Q>,
{
    type Event = EventOf<S>;

    fn changes(
        &self,
        event: &ProjectedEvent<Self::Event>,
    ) -> impl IntoIterator<Item = JobChange<Q>> {
        S::intent_for(&event.event).map(|command| JobChange::Enqueue(self.router.route(command)))
    }
}

impl<S, Router: fmt::Debug> fmt::Debug for SagaJobs<S, Router> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SagaJobs")
            .field("saga", &type_name::<S>())
            .field("router", &self.router)
            .finish()
    }
}

/// Maps the correlation key of an upstream event to the saga instance that reacts.
pub trait SagaCorrelator<S: Saga>: Send + Sync + 'static {
    /// The ID of the saga instance correlated with `key`, or `None` when no instance is.
    ///
    /// `None` is recorded as a refusal ([`SagaCursorView::unmapped_correlation_count`])
    /// and the event is never offered again.
    fn resolve(&self, key: &S::CorrelationKey) -> Option<S::Id>;
}

/// Correlates every upstream event with the saga instance whose ID is the event's
/// correlation key. The default correlator of [`SagaHosting::new`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IdentityCorrelator;

impl<S> SagaCorrelator<S> for IdentityCorrelator
where
    S: Saga<CorrelationKey = <S as Aggregate>::Id>,
{
    fn resolve(&self, key: &S::CorrelationKey) -> Option<S::Id> {
        Some(key.clone())
    }
}

/// Where a hosted saga's cursor stands.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SagaCursorStatus {
    /// The backlog is being reacted to; startup waits for it.
    CatchingUp,
    /// The cursor owns the saga family and follows new commits.
    Active,
    /// A later process claimed the saga family's cursor. This one reacts to nothing while it
    /// waits, and claims the cursor back once that process stopped driving it: its
    /// application shut down, or never became ready.
    Superseded,
    /// The cursor stopped on an error; see [`SagaRef::failure`].
    Failed,
}

/// The last upstream event a saga's cursor refused to react to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SagaRefusalSummary {
    /// The stream of the refused upstream event.
    pub origin_stream: StreamKey,
    /// The version of the refused upstream event on its stream.
    pub origin_version: Version,
    /// Why it was refused: the saga's rejection, or the unmapped correlation key.
    pub detail: Arc<str>,
}

/// One publication of a saga cursor: its status and counts from the same instant.
///
/// The counts are kept in the cursor's checkpoint, so they continue across restarts and
/// takeovers of the saga family.
#[derive(Clone, Debug)]
pub struct SagaCursorView {
    /// Where the cursor stands.
    pub status: SagaCursorStatus,
    /// Upstream events whose reaction the saga accepted, with or without new events.
    pub processed_count: u64,
    /// Upstream events whose reaction the saga rejected.
    pub rejected_count: u64,
    /// Upstream events whose correlation key the [`SagaCorrelator`] mapped to no instance.
    pub unmapped_correlation_count: u64,
    /// The most recent upstream event this cursor rejected or found unmapped since it
    /// started.
    ///
    /// The checkpoint keeps the refusal counts but not this detail, so after a restart or
    /// a takeover it is `None` beside a nonzero [`rejected_count`](Self::rejected_count)
    /// or [`unmapped_correlation_count`](Self::unmapped_correlation_count) until the next
    /// refusal.
    pub last_refusal: Option<SagaRefusalSummary>,
}

/// A cloneable handle on a hosted saga: its instances, read-only, and its cursor.
///
/// Obtain it from [`OpenApp::saga`](crate::OpenApp::saga).
pub struct SagaRef<S: Saga + Hosted> {
    entities: ReadOnlyEntities<S>,
    cursor: SnapshotReader<SagaCursorView>,
    failure: Arc<OnceLock<SharedError>>,
}

impl<S: Saga + Hosted> SagaRef<S> {
    /// The latest published view: status and counts from one publication.
    #[must_use]
    pub fn cursor(&self) -> Arc<SagaCursorView> {
        self.cursor.load()
    }

    /// The underlying snapshot reader of the cursor's view.
    #[must_use]
    pub const fn cursor_reader(&self) -> &SnapshotReader<SagaCursorView> {
        &self.cursor
    }

    /// The latest published status.
    #[must_use]
    pub fn status(&self) -> SagaCursorStatus {
        self.cursor.with(|view| view.status)
    }

    /// The latest published [`SagaCursorView::processed_count`].
    #[must_use]
    pub fn processed_count(&self) -> u64 {
        self.cursor.with(|view| view.processed_count)
    }

    /// The latest published [`SagaCursorView::rejected_count`].
    #[must_use]
    pub fn rejected_count(&self) -> u64 {
        self.cursor.with(|view| view.rejected_count)
    }

    /// The latest published [`SagaCursorView::unmapped_correlation_count`].
    #[must_use]
    pub fn unmapped_correlation_count(&self) -> u64 {
        self.cursor.with(|view| view.unmapped_correlation_count)
    }

    /// The latest published [`SagaCursorView::last_refusal`], which covers this cursor's
    /// lifetime only.
    #[must_use]
    pub fn last_refusal(&self) -> Option<SagaRefusalSummary> {
        self.cursor.with(|view| view.last_refusal.clone())
    }

    /// Why the cursor is [`SagaCursorStatus::Failed`]: the original store, codec or
    /// saga-callback error.
    #[must_use]
    pub fn failure(&self) -> Option<SharedError> {
        self.failure.get().cloned()
    }

    /// The saga's instances, without command or lifecycle authority: only the cursor
    /// submits reactions.
    #[must_use]
    pub const fn entities(&self) -> &ReadOnlyEntities<S> {
        &self.entities
    }

    /// The saga instance `id`, without command or lifecycle authority.
    #[must_use]
    pub fn entity(&self, id: impl Into<S::Id>) -> ReadOnlyEntityRef<S> {
        self.entities.get(id)
    }
}

impl<S: Saga + Hosted> Clone for SagaRef<S> {
    fn clone(&self) -> Self {
        Self {
            entities: self.entities.clone(),
            cursor: self.cursor.clone(),
            failure: Arc::clone(&self.failure),
        }
    }
}

impl<S: Saga + Hosted> fmt::Debug for SagaRef<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let view = self.cursor();
        formatter
            .debug_struct("SagaRef")
            .field("saga", &type_name::<S>())
            .field("status", &view.status)
            .field("processed_count", &view.processed_count)
            .finish_non_exhaustive()
    }
}
