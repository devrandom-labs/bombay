//! One saga reaction: its receipt identity, its decision, and the static list of arms.

use core::marker::PhantomData;
use core::num::NonZeroU128;
use std::sync::Arc;

use mnesis::{DomainEvent, EventOf, React, Saga, Version};
use mnesis_store::inbox::CommandKey;
use mnesis_store::{Decode, Encode, OwningCodec, PersistedEnvelope, StreamKey};
use sha2::{Digest, Sha256};

use crate::ports::outbox::OutboxDraft;

use super::super::command::DecidedEvents;
use super::super::error_cause::SharedError;
use super::super::family_port::ErasedCommand;
use super::super::mnesis_port::FIRST_GENERATION;
use super::super::outbox::OutboxStreamAddressing;
use super::super::{
    CommandId, Decide, DecideError, DecidedTurn, Hosted, OrdinaryCommandId, ProtocolName,
};
use super::hosting::{ReactionEvents, SagaReactionArm};
use super::{SagaCorrelator, SagaRouter};

const REACTION_ID_DOMAIN: &[u8] = b"bombay/durable/saga-react/v1\0";
const REACTION_FINGERPRINT_DOMAIN: &[u8] = b"bombay/durable/saga-react-origin/v1\0";
/// The first byte of every saga reaction's command ID, disjoint from every other
/// command identity on a stream.
const REACTION_ID_TAG: u8 = 0x05;
/// Stands in for an all-zero digest slice, which no command identity may carry.
const ZERO_DIGEST_DISCRIMINATOR: NonZeroU128 =
    NonZeroU128::new(2).expect("two is a nonzero discriminator");

/// The upstream event one saga reaction answers, and the receipt identity derived from it.
///
/// The identity depends on the origin alone, never on what the saga decided, so a replay
/// of the same event offers the same command and the store answers it from its record.
#[derive(Clone, Debug)]
pub(crate) struct ReactionOrigin {
    stream: StreamKey,
    version: Version,
    id: [u8; 32],
    fingerprint: [u8; 32],
}

impl ReactionOrigin {
    pub(crate) fn of(stream: &StreamKey, envelope: &PersistedEnvelope) -> Self {
        let version = envelope.version();
        let mut identity = Sha256::new();
        identity.update(REACTION_ID_DOMAIN);
        update_framed(&mut identity, stream.as_bytes());
        identity.update(version.as_u64().to_be_bytes());
        let mut id: [u8; 32] = identity.finalize().into();
        id[0] = REACTION_ID_TAG;

        let mut origin = Sha256::new();
        origin.update(REACTION_FINGERPRINT_DOMAIN);
        update_framed(&mut origin, stream.as_bytes());
        origin.update(version.as_u64().to_be_bytes());
        update_framed(&mut origin, envelope.event_type().as_bytes());
        update_framed(&mut origin, envelope.payload());
        Self {
            stream: stream.clone(),
            version,
            id,
            fingerprint: origin.finalize().into(),
        }
    }

    pub(crate) const fn stream(&self) -> &StreamKey {
        &self.stream
    }

    pub(crate) const fn version(&self) -> Version {
        self.version
    }

    pub(crate) const fn fingerprint(&self) -> &[u8; 32] {
        &self.fingerprint
    }

    /// The key the reaction's receipt is recorded under on the saga's stream.
    pub(crate) const fn key(&self) -> CommandKey {
        CommandKey {
            id: self.id,
            fingerprint: self.fingerprint,
        }
    }

    /// The command identity the reaction's outbox intents name as their origin.
    pub(crate) fn outbox_command(&self) -> CommandId {
        let mut digest = [0; 16];
        digest.copy_from_slice(&self.id[1..17]);
        let cleared = OrdinaryCommandId::clear_reserved_bit(u128::from_be_bytes(digest));
        let discriminator = NonZeroU128::new(cleared).unwrap_or(ZERO_DIGEST_DISCRIMINATOR);
        CommandId::new(FIRST_GENERATION, discriminator)
    }
}

fn update_framed(digest: &mut Sha256, component: &[u8]) {
    digest.update((component.len() as u64).to_be_bytes());
    digest.update(component);
}

/// The reaction of saga `S` to one decoded upstream event.
struct Reaction<S, E, Codec, Router, const EXTRA: usize> {
    event: E,
    codec: Arc<Codec>,
    router: Arc<Router>,
    saga: PhantomData<fn() -> S>,
}

impl<S, E, Codec, Router, const EXTRA: usize> Decide<S> for Reaction<S, E, Codec, Router, EXTRA>
where
    S: React<E, EXTRA>,
    E: DomainEvent + Send,
    Codec: Encode<S::Command>,
    Router: SagaRouter<S>,
{
    fn decide(
        self: Box<Self>,
        state: &S::State,
    ) -> Result<Option<DecidedTurn<EventOf<S>>>, DecideError<S::Error>> {
        let reacted = S::react(state, &self.event).map_err(DecideError::Domain)?;
        let Some(events) = reacted.and_then(DecidedEvents::from_events) else {
            return Ok(None);
        };
        let derived_outbox = events
            .iter()
            .filter_map(S::intent_for)
            .map(|intent| {
                self.codec
                    .encode(&intent)
                    .map(|payload| {
                        OutboxDraft::new(self.router.route(&intent), Arc::<[u8]>::from(&*payload))
                    })
                    .map_err(|cause| DecideError::IntentEncode(SharedError::new(cause)))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(DecidedTurn {
            events,
            derived_outbox,
        }))
    }
}

/// One upstream event as the `$all` log delivered it.
pub(crate) struct Upstream<'log> {
    pub(crate) stream: &'log StreamKey,
    pub(crate) envelope: &'log PersistedEnvelope,
}

/// What every arm needs to turn an upstream event into a reaction.
pub(crate) struct ReactionContext<'worker, Codec, Correlator, Router> {
    pub(crate) codec: &'worker Arc<Codec>,
    pub(crate) correlator: &'worker Correlator,
    pub(crate) router: &'worker Arc<Router>,
}

/// What one upstream event asks of the saga.
pub(crate) enum Routed<S: Saga + Hosted> {
    /// No arm reads the event, or the saga correlates it to no instance.
    Skipped,
    /// The correlator maps the event's correlation key to no saga instance.
    Unmapped { detail: Arc<str> },
    /// The reaction to submit to the saga instance `id`.
    Reaction {
        id: S::Id,
        command: ErasedCommand<S>,
    },
}

/// The upstream family and event selection of one arm, for startup validation.
pub(crate) struct ArmSource<'hosting> {
    pub(crate) family: &'hosting ProtocolName,
    pub(crate) events: ReactionEvents,
}

/// The upstream family whose events no single arm of `arms` reads: one arm selects no
/// event type at all, or two arms select the same event type.
pub(crate) fn ambiguous_source<'hosting>(
    arms: &[ArmSource<'hosting>],
) -> Option<&'hosting ProtocolName> {
    let mut remaining = arms;
    while let Some((arm, older)) = remaining.split_first() {
        let shared = older
            .iter()
            .any(|other| other.family == arm.family && other.events.overlaps(arm.events));
        if arm.events.is_empty() || shared {
            return Some(arm.family);
        }
        remaining = older;
    }
    None
}

/// The reaction arms of one saga, as a static list ordered from newest to oldest.
pub(crate) trait ReactionList<S, Codec, Correlator, Router>: Send + Sync + 'static
where
    S: Saga + Hosted,
{
    /// Append every arm's source, newest first.
    fn describe<'hosting>(&'hosting self, arms: &mut Vec<ArmSource<'hosting>>);

    /// Route `upstream` through the first arm that reads it. `partitions` holds each
    /// arm's resolved stream partition in [`describe`](Self::describe) order.
    fn route(
        &self,
        context: &ReactionContext<'_, Codec, Correlator, Router>,
        partitions: &[OutboxStreamAddressing],
        upstream: &Upstream<'_>,
    ) -> Result<Routed<S>, SharedError>;
}

impl<S, Codec, Correlator, Router> ReactionList<S, Codec, Correlator, Router> for ()
where
    S: Saga + Hosted,
{
    fn describe<'hosting>(&'hosting self, _arms: &mut Vec<ArmSource<'hosting>>) {}

    fn route(
        &self,
        _context: &ReactionContext<'_, Codec, Correlator, Router>,
        _partitions: &[OutboxStreamAddressing],
        _upstream: &Upstream<'_>,
    ) -> Result<Routed<S>, SharedError> {
        Ok(Routed::Skipped)
    }
}

impl<S, E, Older, Codec, Correlator, Router, const EXTRA: usize>
    ReactionList<S, Codec, Correlator, Router> for (SagaReactionArm<E, EXTRA>, Older)
where
    S: React<E, EXTRA> + Hosted,
    E: DomainEvent + Send + 'static,
    Older: ReactionList<S, Codec, Correlator, Router>,
    Codec: OwningCodec<E> + Encode<S::Command>,
    Correlator: SagaCorrelator<S>,
    Router: SagaRouter<S>,
{
    fn describe<'hosting>(&'hosting self, arms: &mut Vec<ArmSource<'hosting>>) {
        let (arm, older) = self;
        arms.push(ArmSource {
            family: arm.source_family(),
            events: arm.events(),
        });
        older.describe(arms);
    }

    fn route(
        &self,
        context: &ReactionContext<'_, Codec, Correlator, Router>,
        partitions: &[OutboxStreamAddressing],
        upstream: &Upstream<'_>,
    ) -> Result<Routed<S>, SharedError> {
        let (arm, older) = self;
        let Some((partition, older_partitions)) = partitions.split_first() else {
            return Ok(Routed::Skipped);
        };
        let reads = partition.entity_id_of(upstream.stream).is_some()
            && arm.events().selects(upstream.envelope.event_type());
        if !reads {
            return older.route(context, older_partitions, upstream);
        }
        let event = <Codec as Decode<E>>::decode(context.codec, upstream.envelope)
            .map_err(SharedError::new)?;
        let Some(key) = <S as React<E, EXTRA>>::correlate(&event) else {
            return Ok(Routed::Skipped);
        };
        let Some(id) = context.correlator.resolve(&key) else {
            return Ok(Routed::Unmapped {
                detail: Arc::from(format!(
                    "no saga instance is mapped to correlation key {key:?}"
                )),
            });
        };
        Ok(Routed::Reaction {
            id,
            command: ErasedCommand::new(Reaction::<S, E, Codec, Router, EXTRA> {
                event,
                codec: Arc::clone(context.codec),
                router: Arc::clone(context.router),
                saga: PhantomData,
            }),
        })
    }
}
