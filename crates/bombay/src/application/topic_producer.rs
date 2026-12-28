//! Committed events of one aggregate family published to a mesh topic.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use mnesis::{EventOf, Version};
use mnesis_store::StreamKey;
use serde::de::Error as RefusedInput;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::durable::Hosted;
use crate::durable::projection_sink::{ProjectedEvent, ProjectionSink, SinkCatchUp};
use crate::remote_adapter::{MeshIdentity, TopicPublishError, TopicPublisher};

/// Publishes the committed events of aggregate family `A` to a topic.
///
/// `Map` turns one event into the payload subscribers receive, or into `None`
/// for an event that stays private. It is a [`ProjectionSink`]: register the
/// publisher with `App::topic_publisher::<TopicEvent<Payload>>`, then the
/// producer with [`App::projection_sink_with`](crate::App::projection_sink_with)
/// around [`StartupContext::topic_publisher`](crate::StartupContext::topic_publisher).
/// Its [`ProjectionStreamFilter`](crate::durable::ProjectionStreamFilter) must
/// select only streams of `A`.
///
/// # Delivery
/// At least once, in version order within each stream. A batch that fails is
/// published again from its start, also when the failed publication may have
/// left, so subscribers see repeats and deduplicate on
/// ([`TopicEvent::stream`], [`TopicEvent::version`]). A mesh sequence number
/// cannot do that: a restarted producer starts a new sequence.
///
/// Events committed while the application was down are published once its mesh
/// routes are declared, never before a subscriber can reach the publisher.
pub struct TopicProducer<A: Hosted, Payload, Id: MeshIdentity, Map> {
    publisher: Arc<TopicPublisher<TopicEvent<Payload>, Id>>,
    map: Map,
    family: PhantomData<fn() -> A>,
}

impl<A, Payload, Id, Map> TopicProducer<A, Payload, Id, Map>
where
    A: Hosted,
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
    Map: Fn(&ProjectedEvent<EventOf<A>>) -> Option<Payload> + Send + Sync + 'static,
{
    /// Publish what `map` makes of each event through `publisher`.
    #[must_use]
    pub const fn new(publisher: Arc<TopicPublisher<TopicEvent<Payload>, Id>>, map: Map) -> Self {
        Self {
            publisher,
            map,
            family: PhantomData,
        }
    }
}

impl<A: Hosted, Payload, Id: MeshIdentity, Map> fmt::Debug for TopicProducer<A, Payload, Id, Map> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicProducer")
            .field("aggregate", &type_name::<A>())
            .field("payload", &type_name::<Payload>())
            .field("publisher", &self.publisher)
            .finish_non_exhaustive()
    }
}

impl<A, Payload, Id, Map> ProjectionSink for TopicProducer<A, Payload, Id, Map>
where
    A: Hosted,
    Payload: Serialize + Send + Sync + 'static,
    Id: MeshIdentity,
    Map: Fn(&ProjectedEvent<EventOf<A>>) -> Option<Payload> + Send + Sync + 'static,
{
    type Event = EventOf<A>;
    type Error = TopicPublishError<Id::Error>;

    const CATCH_UP: SinkCatchUp = SinkCatchUp::AfterExposure;

    /// Publishes one event at a time and stops at the first error, so no
    /// later event of a stream overtakes a failed one.
    async fn apply_batch(&self, batch: &[ProjectedEvent<Self::Event>]) -> Result<(), Self::Error> {
        for event in batch {
            let Some(payload) = (self.map)(event) else {
                continue;
            };
            let publication = TopicEvent {
                stream: event.stream.clone(),
                version: event.version,
                payload,
            };
            let _receipt = self.publisher.publish(&publication).await?;
        }
        Ok(())
    }
}

/// What a subscriber of a [`TopicProducer`] receives.
///
/// `stream` and `version` name the event for ever: deduplicate on them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicEvent<Payload> {
    /// The stream the event was committed to.
    #[serde(
        serialize_with = "serialize_stream",
        deserialize_with = "deserialize_stream"
    )]
    pub stream: StreamKey,
    /// The event's position in its stream.
    #[serde(
        serialize_with = "serialize_version",
        deserialize_with = "deserialize_version"
    )]
    pub version: Version,
    /// What the producer made of the event.
    pub payload: Payload,
}

fn serialize_stream<Format: Serializer>(
    stream: &StreamKey,
    serializer: Format,
) -> Result<Format::Ok, Format::Error> {
    stream.as_bytes().serialize(serializer)
}

fn deserialize_stream<'de, Format: Deserializer<'de>>(
    deserializer: Format,
) -> Result<StreamKey, Format::Error> {
    Vec::<u8>::deserialize(deserializer).map(StreamKey::from_bytes)
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde hands a `serialize_with` function its field by reference"
)]
fn serialize_version<Format: Serializer>(
    version: &Version,
    serializer: Format,
) -> Result<Format::Ok, Format::Error> {
    version.as_u64().serialize(serializer)
}

fn deserialize_version<'de, Format: Deserializer<'de>>(
    deserializer: Format,
) -> Result<Version, Format::Error> {
    let version = u64::deserialize(deserializer)?;
    Version::new(version)
        .ok_or_else(|| Format::Error::custom("an event version starts at one, not zero"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(stream: &'static [u8], version: u64) -> TopicEvent<String> {
        TopicEvent {
            stream: StreamKey::from_bytes(stream),
            version: Version::new(version).expect("versions start at one"),
            payload: "paid".to_owned(),
        }
    }

    #[test]
    fn an_event_keeps_its_identity_across_the_wire() {
        for sent in [
            event(b"", 1),
            event(&[0, 0xff, b'"'], u64::MAX - 1),
            event(b"order-7", u64::MAX),
        ] {
            let wire = serde_json::to_string(&sent).expect("the event serializes");
            let received: TopicEvent<String> =
                serde_json::from_str(&wire).expect("the event parses");
            assert_eq!(received, sent);
        }
    }

    #[test]
    fn an_event_without_a_version_is_refused() {
        let refused = serde_json::from_str::<TopicEvent<String>>(
            r#"{"stream":[1],"version":0,"payload":"paid"}"#,
        );
        assert!(refused.is_err(), "{refused:?}");
    }
}
