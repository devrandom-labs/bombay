//! Sagas: event-sourced processes that react to upstream events exactly once
//! ([`App::saga`](crate::App::saga)).
//!
//! A `mnesis::Saga` is hosted as one Entity family. A checkpointed cursor follows the
//! store's `$all` log and turns each upstream event into one command of the saga
//! instance it correlates to. The command's receipt is keyed by the upstream event, so
//! a replayed event is answered from the store's record instead of being decided twice,
//! and the commands the saga asks for are committed with its events as outbox intents.

use core::any::type_name;
use core::fmt;
use std::sync::{Arc, OnceLock};

use mnesis::{Aggregate, Saga, Version};
use mnesis_store::checkpoint::CheckpointStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::state::SnapshotStore;
use mnesis_store::table::{AtomicProjectionStore, StateTableStore};
use mnesis_store::{AllWatermarkStore, RawEventStore, StreamKey, WakeSource};

use crate::local::snapshot::SnapshotReader;
use crate::ports::identity::ProtocolName;
use crate::ports::outbox::{ExternalEffectContract, OwnedOutboxRoute};

use super::Hosted;
use super::aggregate::ReadOnlyEntityRef;
use super::entities::ReadOnlyEntities;
use super::error_cause::SharedError;

pub use hosting::{SagaHosting, SagaReactionArm};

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

/// Chooses where each command a saga asks for is published.
///
/// The route is committed with the saga's events, so it must depend on `command` alone.
pub trait SagaRouter<S: Saga>: Send + Sync + 'static {
    /// The outbox route of `command`.
    fn route(&self, command: &S::Command) -> OwnedOutboxRoute;
}

/// Routes every command of a saga to one external destination named after its family,
/// as an idempotent effect. The default router of [`SagaHosting`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FamilySagaRouter {
    destination: Arc<[u8]>,
}

impl FamilySagaRouter {
    /// Route to the external destination named `family`.
    #[must_use]
    pub fn new(family: &ProtocolName) -> Self {
        Self {
            destination: Arc::from(family.as_str().as_bytes()),
        }
    }
}

impl<S: Saga> SagaRouter<S> for FamilySagaRouter {
    fn route(&self, _command: &S::Command) -> OwnedOutboxRoute {
        OwnedOutboxRoute::External {
            destination: Arc::clone(&self.destination),
            contract: ExternalEffectContract::Idempotent,
        }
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
    /// A later process claimed the saga family's cursor; this one stopped cleanly.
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
/// Obtain it from [`RunningApp::saga`](crate::RunningApp::saga) or, for a later
/// registration, from [`StartupContext::saga`](crate::StartupContext::saga).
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
