//! Committed events of one aggregate family published to a mesh topic.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use std::sync::Arc;

use mnesis::{EventOf, Version};
use mnesis_store::StreamKey;
use serde::de::Error as RefusedInput;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::OpenApp;
use super::mesh_identity::HasIdentity;
use super::registration::StartupError;
use super::store_state::HasStore;
use crate::durable::namespace::StreamAddressing;
use crate::durable::projection::{ProjectionOwner, ProjectionStreamFilter};
use crate::durable::projection_sink::{
    ProjectedEvent, ProjectionSink, ProjectionSinkBackend, ProjectionSinkCodec,
    ProjectionSinkHosting, SinkCatchUp, SinkRef,
};
use crate::durable::{ConfiguredStore, DurableStoreBackend, Entities, Hosted};
use crate::ports::identity::ProtocolName;
use crate::ports::topic::{TopicName, TopicPublisherConfig};
use crate::remote_adapter::{MeshIdentity, TopicPublishError, TopicPublisher};

/// Publishes the committed events of aggregate family `A` to a topic.
///
/// `Map` turns one event into the payload subscribers receive, or into `None`
/// for an event that stays private. [`OpenApp::topic_producer`] opens the publisher
/// and hosts the producer over the streams of `A`.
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
    const fn new(publisher: Arc<TopicPublisher<TopicEvent<Payload>, Id>>, map: Map) -> Self {
        Self {
            publisher,
            map,
            family: PhantomData,
        }
    }
}

/// Where a [`TopicProducer`] publishes, and the checkpoint it resumes from.
#[derive(Clone, Debug)]
pub struct TopicProducerHosting {
    name: ProtocolName,
    owner: ProjectionOwner,
    topic: TopicName,
    config: TopicPublisherConfig,
}

impl TopicProducerHosting {
    /// Publish to `topic`, with the checkpoint stored as `name` and owned by `owner`.
    ///
    /// The publisher is [`TopicPublisherConfig::standard`] until [`Self::publisher`] says
    /// otherwise.
    #[must_use]
    pub fn new(name: ProtocolName, owner: ProjectionOwner, topic: TopicName) -> Self {
        Self {
            name,
            owner,
            topic,
            config: TopicPublisherConfig::standard(),
        }
    }

    /// Open the publisher with `config`.
    #[must_use]
    pub fn publisher(mut self, config: TopicPublisherConfig) -> Self {
        self.config = config;
        self
    }
}

#[allow(
    private_bounds,
    reason = "the runtime alone opens and closes an application's identity"
)]
impl<Backend, Codec, Authority, Mig, Id>
    OpenApp<HasStore<ConfiguredStore<Backend, Codec, Authority, Mig>>, HasIdentity<Id>>
where
    Backend: DurableStoreBackend + ProjectionSinkBackend,
    Codec: Send + Sync + 'static,
    Authority: Send + Sync + 'static,
    Mig: Send + Sync + 'static,
    Id: MeshIdentity,
{
    /// Publish the committed events of `entities` to a topic, as `map` turns each into a
    /// payload or into `None` for an event that stays private.
    ///
    /// Publishing starts once [`Self::ready`] declared the routes, so a subscriber can
    /// reach the publisher before the first event leaves. See [`TopicProducer`] for what
    /// subscribers may rely on.
    ///
    /// # Errors
    /// As [`Self::topic_publisher`] and [`Self::projection_sink`].
    pub async fn topic_producer<A, Payload, Map>(
        &mut self,
        hosting: TopicProducerHosting,
        entities: &Entities<A>,
        map: Map,
    ) -> Result<SinkRef<TopicProducer<A, Payload, Id, Map>>, StartupError>
    where
        A: Hosted,
        Payload: Serialize + Send + Sync + 'static,
        Map: Fn(&ProjectedEvent<EventOf<A>>) -> Option<Payload> + Send + Sync + 'static,
        Codec: ProjectionSinkCodec<TopicProducer<A, Payload, Id, Map>>,
    {
        let TopicProducerHosting {
            name,
            owner,
            topic,
            config,
        } = hosting;
        let filter = match entities.addressing() {
            StreamAddressing::Namespaced(namespace) => {
                ProjectionStreamFilter::Namespaces(vec![namespace.clone()])
            }
            StreamAddressing::DedicatedFamily(family) => {
                ProjectionStreamFilter::Families(vec![family.clone()])
            }
            // The store holds the streams of `A` alone.
            StreamAddressing::Dedicated | StreamAddressing::AssignedExisting => {
                ProjectionStreamFilter::StoreScope
            }
        };
        let publisher = self.topic_publisher(topic, config).await?;
        self.projection_sink(
            ProjectionSinkHosting::new(name, owner, TopicProducer::new(publisher, map))
                .filter(filter),
        )
        .await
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
