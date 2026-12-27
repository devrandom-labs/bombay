//! Configuration of one hosted saga ([`App::saga`](crate::App::saga)).

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::time::Duration;
use std::sync::Arc;

use mnesis::{Aggregate, Saga};

use crate::entity::{DirectoryConfig, EntityCapacity};
use crate::local::outbox_relay::OutboxRelayConfig;
use crate::ports::identity::ProtocolName;
use crate::ports::outbox::SystemOutboxClock;

use super::super::replay::{BackendSnapshots, CustomSnapshots, NoSnapshots};
use super::{FamilySagaRouter, IdentityCorrelator};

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
    pub(crate) relay: OutboxRelayConfig,
    pub(crate) checkpoint_every: NonZeroU64,
    pub(crate) capacity: Option<EntityCapacity>,
    pub(crate) directory: Option<DirectoryConfig>,
    pub(crate) idle_passivate_after: Option<Duration>,
}

/// Configuration of one saga for [`App::saga`](crate::App::saga).
///
/// A saga is an event-sourced process: each instance is an Entity of `family`, and it
/// advances by reacting to the events of other families. Every reaction is committed
/// with a receipt keyed by the upstream event, so an event is reacted to exactly once
/// across crashes and restarts. The commands a reaction's events ask for
/// (`Saga::intent_for`) are committed in the same write as outbox intents and published
/// through `Transport`.
///
/// One process at a time drives the saga's cursor over a store: a later process hosting
/// the same `family` takes the cursor over and the earlier one stops as
/// [`SagaCursorStatus::Superseded`](super::SagaCursorStatus::Superseded).
pub struct SagaHosting<
    S,
    Transport,
    Reactions = (),
    Correlator = IdentityCorrelator,
    Router = FamilySagaRouter,
    Snap = NoSnapshots,
    Clock = SystemOutboxClock,
> {
    pub(crate) settings: SagaSettings,
    pub(crate) transport: Transport,
    pub(crate) clock: Clock,
    pub(crate) reactions: Reactions,
    pub(crate) correlator: Correlator,
    pub(crate) router: Router,
    pub(crate) snapshots: Snap,
    pub(crate) saga: S,
}

impl<S, Transport> SagaHosting<S, Transport>
where
    S: Saga<CorrelationKey = <S as Aggregate>::Id>,
{
    /// Host `saga` as Entity family `family`, publishing its intents through `transport`.
    ///
    /// Each upstream event's correlation key is the ID of the saga instance that reacts
    /// to it. Add at least one reaction with [`Self::react_from_family`].
    #[must_use]
    pub fn new(saga: S, family: ProtocolName, transport: Transport) -> Self {
        Self::correlated(saga, family, transport, IdentityCorrelator)
    }
}

impl<S, Transport> SagaHosting<S, Transport> {
    /// How many observed events the cursor lets pass between two checkpoints unless
    /// [`Self::checkpoint_every`] says otherwise.
    pub const DEFAULT_CHECKPOINT_CADENCE: NonZeroU64 = DEFAULT_CHECKPOINT_CADENCE;
}

impl<S, Transport, Correlator> SagaHosting<S, Transport, (), Correlator> {
    /// [`Self::new`] for a saga whose correlation key is not its instance ID:
    /// `correlator` maps each key to the instance that reacts.
    #[must_use]
    pub fn correlated(
        saga: S,
        family: ProtocolName,
        transport: Transport,
        correlator: Correlator,
    ) -> Self {
        Self {
            router: FamilySagaRouter::new(&family),
            settings: SagaSettings {
                family,
                relay: OutboxRelayConfig::standard(),
                checkpoint_every: DEFAULT_CHECKPOINT_CADENCE,
                capacity: None,
                directory: None,
                idle_passivate_after: None,
            },
            transport,
            clock: SystemOutboxClock,
            reactions: (),
            correlator,
            snapshots: NoSnapshots,
            saga,
        }
    }
}

impl<S, Transport, Reactions, Correlator, Router, Snap, Clock>
    SagaHosting<S, Transport, Reactions, Correlator, Router, Snap, Clock>
{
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

    /// Route the saga's intents with `router` instead of to its own family name.
    #[must_use]
    pub fn with_router<NextRouter>(
        self,
        router: NextRouter,
    ) -> SagaHosting<S, Transport, Reactions, Correlator, NextRouter, Snap, Clock> {
        SagaHosting {
            settings: self.settings,
            transport: self.transport,
            clock: self.clock,
            reactions: self.reactions,
            correlator: self.correlator,
            router,
            snapshots: self.snapshots,
            saga: self.saga,
        }
    }

    /// Publish the saga's intents under an explicit clock and relay configuration.
    #[must_use]
    pub fn with_outbox_driver<NextClock>(
        self,
        clock: NextClock,
        config: OutboxRelayConfig,
    ) -> SagaHosting<S, Transport, Reactions, Correlator, Router, Snap, NextClock> {
        SagaHosting {
            settings: SagaSettings {
                relay: config,
                ..self.settings
            },
            transport: self.transport,
            clock,
            reactions: self.reactions,
            correlator: self.correlator,
            router: self.router,
            snapshots: self.snapshots,
            saga: self.saga,
        }
    }

    /// Snapshot each saga instance's state in the application's store every `cadence`
    /// events.
    #[must_use]
    pub fn snapshot_every(
        self,
        cadence: NonZeroU64,
    ) -> SagaHosting<S, Transport, Reactions, Correlator, Router, BackendSnapshots, Clock> {
        self.with_snapshots(BackendSnapshots { cadence })
    }

    /// Snapshot each saga instance's state in `snapshot_store` every `cadence` events.
    #[must_use]
    pub fn snapshot_every_with<SS>(
        self,
        cadence: NonZeroU64,
        snapshot_store: SS,
    ) -> SagaHosting<S, Transport, Reactions, Correlator, Router, CustomSnapshots<SS>, Clock> {
        self.with_snapshots(CustomSnapshots {
            cadence,
            store: Arc::new(snapshot_store),
        })
    }

    fn with_snapshots<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> SagaHosting<S, Transport, Reactions, Correlator, Router, NextSnap, Clock> {
        SagaHosting {
            settings: self.settings,
            transport: self.transport,
            clock: self.clock,
            reactions: self.reactions,
            correlator: self.correlator,
            router: self.router,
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
    ) -> SagaHosting<
        S,
        Transport,
        (SagaReactionArm<E, EXTRA>, Reactions),
        Correlator,
        Router,
        Snap,
        Clock,
    > {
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
    ) -> SagaHosting<
        S,
        Transport,
        (SagaReactionArm<E, EXTRA>, Reactions),
        Correlator,
        Router,
        Snap,
        Clock,
    > {
        self.with_arm(family, ReactionEvents::Named(event_types))
    }

    fn with_arm<E, const EXTRA: usize>(
        self,
        source_family: ProtocolName,
        events: ReactionEvents,
    ) -> SagaHosting<
        S,
        Transport,
        (SagaReactionArm<E, EXTRA>, Reactions),
        Correlator,
        Router,
        Snap,
        Clock,
    > {
        let arm = SagaReactionArm {
            source_family,
            events,
            event: PhantomData,
        };
        SagaHosting {
            settings: self.settings,
            transport: self.transport,
            clock: self.clock,
            reactions: (arm, self.reactions),
            correlator: self.correlator,
            router: self.router,
            snapshots: self.snapshots,
            saga: self.saga,
        }
    }
}

impl<S, Transport, Reactions, Correlator, Router, Snap, Clock> fmt::Debug
    for SagaHosting<S, Transport, Reactions, Correlator, Router, Snap, Clock>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SagaHosting")
            .field("saga", &type_name::<S>())
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}
