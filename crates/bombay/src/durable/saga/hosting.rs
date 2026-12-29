//! Configuration of one hosted saga ([`OpenApp::saga`](crate::OpenApp::saga)).

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use mnesis::{Aggregate, Saga};

use crate::entity::{DirectoryConfig, EntityCapacity};
use crate::ports::identity::ProtocolName;
use crate::ports::job::JobQueueSchema;

use super::super::Hosted;
use super::super::job::{FedBy, JobQueueHosting};
use super::super::replay::{BackendSnapshots, CustomSnapshots, NoSnapshots};
use super::{IdentityCorrelator, PayloadRouter, SagaJobs, SagaRouter};

const DEFAULT_CHECKPOINT_CADENCE: NonZeroU64 =
    NonZeroU64::new(64).expect("the default cadence is nonzero");

/// Which events of its upstream family one reaction arm reads.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReactionEvents {
    /// Every event of the family.
    Every,
    /// Only events whose type name is listed; no other event is decoded.
    Named(&'static [&'static str]),
}

impl ReactionEvents {
    pub(crate) fn selects(self, event_type: &str) -> bool {
        match self {
            Self::Every => true,
            Self::Named(names) => names.contains(&event_type),
        }
    }

    /// Whether some event type is read by both selections.
    pub(crate) fn overlaps(self, other: Self) -> bool {
        match (self, other) {
            (Self::Every, _) | (_, Self::Every) => true,
            (Self::Named(names), Self::Named(others)) => {
                names.iter().any(|name| others.contains(name))
            }
        }
    }

    /// Whether the selection reads no event at all.
    pub(crate) const fn is_empty(self) -> bool {
        matches!(self, Self::Named([]))
    }
}

/// One reaction of a saga: the upstream family whose events of type `E` it reads.
///
/// Built by [`SagaHosting::react_from_family`] and
/// [`SagaHosting::react_from_family_events`]; it appears only in the type of a
/// configured [`SagaHosting`]. `EXTRA` is the `N` of the saga's `React<E, N>`.
pub struct SagaReactionArm<E, const EXTRA: usize = 0> {
    source_family: ProtocolName,
    events: ReactionEvents,
    event: PhantomData<fn() -> E>,
}

impl<E, const EXTRA: usize> SagaReactionArm<E, EXTRA> {
    pub(crate) const fn source_family(&self) -> &ProtocolName {
        &self.source_family
    }

    pub(crate) const fn events(&self) -> ReactionEvents {
        self.events
    }
}

impl<E, const EXTRA: usize> Clone for SagaReactionArm<E, EXTRA> {
    fn clone(&self) -> Self {
        Self {
            source_family: self.source_family.clone(),
            events: self.events,
            event: PhantomData,
        }
    }
}

impl<E, const EXTRA: usize> fmt::Debug for SagaReactionArm<E, EXTRA> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SagaReactionArm")
            .field("event", &type_name::<E>())
            .field("source_family", &self.source_family)
            .field("events", &self.events)
            .finish()
    }
}

/// The settings of a hosted saga that no type parameter depends on.
#[derive(Clone, Debug)]
pub(crate) struct SagaSettings {
    pub(crate) family: ProtocolName,
    pub(crate) checkpoint_every: NonZeroU64,
    pub(crate) capacity: Option<EntityCapacity>,
    pub(crate) directory: Option<DirectoryConfig>,
    pub(crate) idle_passivate_after: Option<Duration>,
}

/// A saga whose commands have no queue yet: name one with [`SagaHosting::on_queue`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NoQueue;

/// Configuration of one saga for [`OpenApp::saga`](crate::OpenApp::saga).
///
/// A saga is an event-sourced process: each instance is an Entity of `family`, and it
/// advances by reacting to the events of other families. Every reaction is committed
/// with a receipt keyed by the upstream event, so an event is reacted to exactly once
/// across crashes and restarts. The commands a reaction's events ask for
/// (`Saga::intent_for`) become jobs of the queue given to [`Self::on_queue`], derived from
/// the committed events themselves.
///
/// One process at a time drives the saga's cursor over a store: a later process hosting
/// the same `family` takes the cursor over and the earlier one stands by as
/// [`SagaCursorStatus::Superseded`](super::SagaCursorStatus::Superseded), until the later
/// one stops. Every process runs jobs of the saga's queue.
pub struct SagaHosting<
    S,
    Queue = NoQueue,
    Reactions = (),
    Correlator = IdentityCorrelator,
    Snap = NoSnapshots,
> {
    pub(crate) settings: SagaSettings,
    pub(crate) queue: Queue,
    pub(crate) reactions: Reactions,
    pub(crate) correlator: Correlator,
    pub(crate) snapshots: Snap,
    pub(crate) saga: S,
}

impl<S> SagaHosting<S>
where
    S: Saga<CorrelationKey = <S as Aggregate>::Id>,
{
    /// Host `saga` as Entity family `family`.
    ///
    /// Each upstream event's correlation key is the ID of the saga instance that reacts
    /// to it. Add at least one reaction with [`Self::react_from_family`], and the queue
    /// that runs the saga's commands with [`Self::on_queue`].
    #[must_use]
    pub const fn new(saga: S, family: ProtocolName) -> Self {
        Self::correlated(saga, family, IdentityCorrelator)
    }
}

impl<S> SagaHosting<S> {
    /// How many observed events the cursor lets pass between two checkpoints unless
    /// [`Self::checkpoint_every`] says otherwise.
    pub const DEFAULT_CHECKPOINT_CADENCE: NonZeroU64 = DEFAULT_CHECKPOINT_CADENCE;
}

impl<S, Correlator> SagaHosting<S, NoQueue, (), Correlator> {
    /// [`Self::new`] for a saga whose correlation key is not its instance ID:
    /// `correlator` maps each key to the instance that reacts.
    #[must_use]
    pub const fn correlated(saga: S, family: ProtocolName, correlator: Correlator) -> Self {
        Self {
            settings: SagaSettings {
                family,
                checkpoint_every: DEFAULT_CHECKPOINT_CADENCE,
                capacity: None,
                directory: None,
                idle_passivate_after: None,
            },
            queue: NoQueue,
            reactions: (),
            correlator,
            snapshots: NoSnapshots,
            saga,
        }
    }
}

/// A saga whose commands feed `Q`'s hosting as `Router` turns them into jobs.
type QueuedSaga<S, Q, Worker, Router, Sources, Reactions, Correlator, Snap> = SagaHosting<
    S,
    JobQueueHosting<Q, Worker, (FedBy<S, SagaJobs<S, Router>>, Sources)>,
    Reactions,
    Correlator,
    Snap,
>;

impl<S: Saga + Hosted, Reactions, Correlator, Snap>
    SagaHosting<S, NoQueue, Reactions, Correlator, Snap>
{
    /// Run each command of the saga as one job of `queue`, whose payload is built from the
    /// command by its `From` implementation.
    ///
    /// The application hosts `queue` with the saga, so it is not registered again. Give it
    /// an [`intake_start`](JobQueueHosting::intake_start) when the store may already hold
    /// events the first time it starts.
    #[must_use]
    pub fn on_queue<Q, Worker, Sources>(
        self,
        queue: JobQueueHosting<Q, Worker, Sources>,
    ) -> QueuedSaga<S, Q, Worker, PayloadRouter, Sources, Reactions, Correlator, Snap>
    where
        Q: JobQueueSchema<Payload: From<S::Command>>,
    {
        self.on_queue_with(queue, PayloadRouter)
    }

    /// [`Self::on_queue`] with `router` building the job of each command.
    #[must_use]
    pub fn on_queue_with<Q, Worker, Sources, Router>(
        self,
        queue: JobQueueHosting<Q, Worker, Sources>,
        router: Router,
    ) -> QueuedSaga<S, Q, Worker, Router, Sources, Reactions, Correlator, Snap>
    where
        Q: JobQueueSchema,
        Router: SagaRouter<S, Q>,
    {
        let queue =
            queue.fed_by_family::<S, _>(self.settings.family.clone(), SagaJobs::new(router));
        SagaHosting {
            settings: self.settings,
            queue,
            reactions: self.reactions,
            correlator: self.correlator,
            snapshots: self.snapshots,
            saga: self.saga,
        }
    }
}

impl<S, Queue, Reactions, Correlator, Snap> SagaHosting<S, Queue, Reactions, Correlator, Snap> {
    /// The Entity family the saga's instances are hosted under.
    #[must_use]
    pub const fn family(&self) -> &ProtocolName {
        &self.settings.family
    }

    /// Checkpoint the cursor after every `cadence` observed events.
    ///
    /// A refused reaction is checkpointed at once whatever the cadence, and shutdown
    /// writes a final checkpoint.
    #[must_use]
    pub const fn checkpoint_every(mut self, cadence: NonZeroU64) -> Self {
        self.settings.checkpoint_every = cadence;
        self
    }

    /// Override the saga family's resident and concurrent-hydration capacity.
    ///
    /// When the family is full, the cursor retires the settled instance it used least
    /// recently — or another resident hosted by a [`SagaRef`](super::SagaRef) read if
    /// none remain in its settled set — to host the next one.
    #[must_use]
    pub const fn capacity(mut self, capacity: EntityCapacity) -> Self {
        self.settings.capacity = Some(capacity);
        self
    }

    /// Override the saga family's sharded directory configuration.
    #[must_use]
    pub const fn directory(mut self, directory: DirectoryConfig) -> Self {
        self.settings.directory = Some(directory);
        self
    }

    /// Retire a saga instance's actor once it has been idle for `idle_after`.
    #[must_use]
    pub const fn idle_passivate_after(mut self, idle_after: Duration) -> Self {
        self.settings.idle_passivate_after = Some(idle_after);
        self
    }

    /// Snapshot each saga instance's state in the application's store every `cadence`
    /// events.
    #[must_use]
    pub fn snapshot_every(
        self,
        cadence: NonZeroU64,
    ) -> SagaHosting<S, Queue, Reactions, Correlator, BackendSnapshots> {
        self.with_snapshots(BackendSnapshots { cadence })
    }

    /// Snapshot each saga instance's state in `snapshot_store` every `cadence` events.
    #[must_use]
    pub fn snapshot_every_with<SS>(
        self,
        cadence: NonZeroU64,
        snapshot_store: SS,
    ) -> SagaHosting<S, Queue, Reactions, Correlator, CustomSnapshots<SS>> {
        self.with_snapshots(CustomSnapshots {
            cadence,
            store: Arc::new(snapshot_store),
        })
    }

    fn with_snapshots<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> SagaHosting<S, Queue, Reactions, Correlator, NextSnap> {
        SagaHosting {
            settings: self.settings,
            queue: self.queue,
            reactions: self.reactions,
            correlator: self.correlator,
            snapshots,
            saga: self.saga,
        }
    }

    /// React to every event of type `E` that Entity family `family` commits.
    ///
    /// `EXTRA` is the `N` of the saga's `React<E, N>` implementation.
    #[must_use]
    pub fn react_from_family<E, const EXTRA: usize>(
        self,
        family: ProtocolName,
    ) -> SagaHosting<S, Queue, (SagaReactionArm<E, EXTRA>, Reactions), Correlator, Snap> {
        self.with_arm(family, ReactionEvents::Every)
    }

    /// React only to the events of `family` whose type name is in `event_types`.
    ///
    /// No other event of the family is decoded, so `E` need not describe them. Two
    /// reactions may read one family when their `event_types` share no name; an empty
    /// `event_types` is refused at startup.
    #[must_use]
    pub fn react_from_family_events<E, const EXTRA: usize>(
        self,
        family: ProtocolName,
        event_types: &'static [&'static str],
    ) -> SagaHosting<S, Queue, (SagaReactionArm<E, EXTRA>, Reactions), Correlator, Snap> {
        self.with_arm(family, ReactionEvents::Named(event_types))
    }

    fn with_arm<E, const EXTRA: usize>(
        self,
        source_family: ProtocolName,
        events: ReactionEvents,
    ) -> SagaHosting<S, Queue, (SagaReactionArm<E, EXTRA>, Reactions), Correlator, Snap> {
        let arm = SagaReactionArm {
            source_family,
            events,
            event: PhantomData,
        };
        SagaHosting {
            settings: self.settings,
            queue: self.queue,
            reactions: (arm, self.reactions),
            correlator: self.correlator,
            snapshots: self.snapshots,
            saga: self.saga,
        }
    }
}

impl<S, Queue, Reactions, Correlator, Snap> fmt::Debug
    for SagaHosting<S, Queue, Reactions, Correlator, Snap>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SagaHosting")
            .field("saga", &type_name::<S>())
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}
