//! One saga reaction: its receipt identity, its decision, and the static list of arms.

use core::marker::PhantomData;
use std::sync::Arc;

use mnesis::{DomainEvent, EventOf, React, Saga, Version};
use mnesis_store::inbox::CommandKey;
use mnesis_store::{Decode, OwningCodec, PersistedEnvelope, StreamKey};
use sha2::{Digest, Sha256};

use super::super::command::DecidedEvents;
use super::super::error_cause::SharedError;
use super::super::family_port::ErasedCommand;
use super::super::job::digest::update_framed;
use super::super::namespace::StreamAddressing;
use super::super::{Decide, Hosted, ProtocolName};
use super::SagaCorrelator;
use super::hosting::{ReactionEvents, SagaReactionArm};

const REACTION_ID_DOMAIN: &[u8] = b"bombay/durable/saga-react/v1\0";
const REACTION_FINGERPRINT_DOMAIN: &[u8] = b"bombay/durable/saga-react-origin/v1\0";
/// The first byte of every saga reaction's command ID, disjoint from every other
/// command identity on a stream.
const REACTION_ID_TAG: u8 = 0x05;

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
}

/// The reaction of saga `S` to one decoded upstream event.
struct Reaction<S, E, const EXTRA: usize> {
    event: E,
    saga: PhantomData<fn() -> S>,
}

impl<S, E, const EXTRA: usize> Decide<S> for Reaction<S, E, EXTRA>
where
    S: React<E, EXTRA>,
    E: DomainEvent + Send,
{
    fn decide(
        self: Box<Self>,
        state: &S::State,
    ) -> Result<Option<DecidedEvents<EventOf<S>>>, S::Error> {
        S::react(state, &self.event).map(|events| events.and_then(DecidedEvents::from_events))
    }
}

/// One upstream event as the `$all` log delivered it.
pub(crate) struct Upstream<'log> {
    pub(crate) stream: &'log StreamKey,
    pub(crate) envelope: &'log PersistedEnvelope,
}

/// What every arm needs to turn an upstream event into a reaction.
pub(crate) struct ReactionContext<'worker, Codec, Correlator> {
    pub(crate) codec: &'worker Codec,
    pub(crate) correlator: &'worker Correlator,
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
pub(crate) trait ReactionList<S, Codec, Correlator>: Send + Sync + 'static
where
    S: Saga + Hosted,
{
    /// Append every arm's source, newest first.
    fn describe<'hosting>(&'hosting self, arms: &mut Vec<ArmSource<'hosting>>);

    /// Route `upstream` through the first arm that reads it. `partitions` holds each
    /// arm's resolved stream partition in [`describe`](Self::describe) order.
    fn route(
        &self,
        context: &ReactionContext<'_, Codec, Correlator>,
        partitions: &[StreamAddressing],
        upstream: &Upstream<'_>,
    ) -> Result<Routed<S>, SharedError>;
}

impl<S, Codec, Correlator> ReactionList<S, Codec, Correlator> for ()
where
    S: Saga + Hosted,
{
    fn describe<'hosting>(&'hosting self, _arms: &mut Vec<ArmSource<'hosting>>) {}

    fn route(
        &self,
        _context: &ReactionContext<'_, Codec, Correlator>,
        _partitions: &[StreamAddressing],
        _upstream: &Upstream<'_>,
    ) -> Result<Routed<S>, SharedError> {
        Ok(Routed::Skipped)
    }
}

impl<S, E, Older, Codec, Correlator, const EXTRA: usize> ReactionList<S, Codec, Correlator>
    for (SagaReactionArm<E, EXTRA>, Older)
where
    S: React<E, EXTRA> + Hosted,
    E: DomainEvent + Send + 'static,
    Older: ReactionList<S, Codec, Correlator>,
    Codec: OwningCodec<E>,
    Correlator: SagaCorrelator<S>,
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
        context: &ReactionContext<'_, Codec, Correlator>,
        partitions: &[StreamAddressing],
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
            command: ErasedCommand::new(Reaction::<S, E, EXTRA> {
                event,
                saga: PhantomData,
            }),
        })
    }
}
