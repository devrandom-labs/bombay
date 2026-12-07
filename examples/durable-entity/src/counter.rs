//! One `mnesis` aggregate and the result schema that makes its commands replayable.

use core::array::TryFromSliceError;
use core::convert::Infallible;

use bombay::durable::{Decision, Model};
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::CommandOutcome;
use mnesis_store::{EventMorsel, JsonCodec, Payload, PersistedEnvelope, SchemaVersion};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub enum Event {
    Bumped,
}

#[derive(Debug)]
pub struct Total(u32);

impl AggregateState for Total {
    type Event = Event;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, _: &Event) -> Self {
        Self(self.0 + 1)
    }
}

#[mnesis::aggregate(state = Total, error = Infallible, id = String)]
pub struct Counter;

impl Handle<()> for Counter {
    fn handle(_: &Total, (): ()) -> Result<Option<Events<Event>>, Infallible> {
        Ok(Some(Events::new(Event::Bumped)))
    }
}

type Decided = Decision<u32, Infallible>;

#[derive(Debug, thiserror::Error)]
pub enum Unreadable {
    #[error("this family records no rejections")]
    Rejected,
    #[error("unknown result schema")]
    Schema,
    #[error("total is not four bytes")]
    Total(#[from] TryFromSliceError),
}

#[derive(Default)]
pub struct CounterModel(JsonCodec);

impl Model for CounterModel {
    type Aggregate = Counter;
    type Command = ();
    type Reply = u32;
    type Codec = JsonCodec;
    type Metadata = ();
    type VerifyError = Infallible;
    type UpcastError = Infallible;
    type CommandError = Infallible;
    type ResultError = Unreadable;

    fn codec(&self) -> &JsonCodec {
        &self.0
    }

    fn metadata(&self) -> &() {
        &()
    }

    fn event_schema(&self, _: &str) -> SchemaVersion {
        SchemaVersion::INITIAL
    }

    fn verify(&self, _: &PersistedEnvelope) -> Result<(), Infallible> {
        Ok(())
    }

    fn upcast<'e>(&self, event: EventMorsel<'e>) -> Result<EventMorsel<'e>, Infallible> {
        Ok(event)
    }

    fn decode_command(&self, _: &[u8]) -> Result<(), Infallible> {
        Ok(())
    }

    fn reply(&self, prior: &Total, _: &[u8], _: Option<&Events<Event>>) -> u32 {
        prior.0 + 1
    }

    fn encode_result(&self, value: &Decided) -> Result<CommandOutcome, Unreadable> {
        let (Decision::Changed(total) | Decision::NoOp(total)) = value else {
            return Err(Unreadable::Rejected);
        };
        let bytes = Bytes::copy_from_slice(&total.to_be_bytes());
        Ok(CommandOutcome {
            schema: SchemaVersion::INITIAL,
            payload: Payload::from_bytes(bytes).expect("four bytes fit a payload"),
        })
    }

    fn decode_result(&self, record: &CommandOutcome) -> Result<Decided, Unreadable> {
        if record.schema != SchemaVersion::INITIAL {
            return Err(Unreadable::Schema);
        }
        let total = <[u8; 4]>::try_from(record.payload.as_slice())?;
        Ok(Decision::Changed(u32::from_be_bytes(total)))
    }
}
