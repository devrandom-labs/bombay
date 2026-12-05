//! The public Entity path with the actual Mnesis aggregate and inbox adapters.

use core::cell::Cell;
use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroU128};
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mnesis::{Aggregate, Events, Handle, Id};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::CommandOutcome;
use mnesis_store::{EventMorsel, Payload, PersistedEnvelope, SchemaVersion};

use crate::entity::EntityId;
use crate::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};

use super::super::{
    CommandGeneration, CommandId, CommandOffer, Decision, Model, Namespace, OrdinaryCommandId,
};
use super::{Codec, Counter, Increment, Malformed};

pub(crate) mod assignment;
pub(crate) mod inbox;
mod transactions;

pub(crate) const FIRST: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
pub(crate) const CHANGE: &[u8] = &[1, 1, 2, 3];
pub(crate) const NO_OP: &[u8] = &[1, 2, 2, 3];
pub(crate) const REJECT: &[u8] = &[1, 3, 2, 3];

pub(crate) fn namespace() -> Namespace {
    family_namespace("wallet")
}

fn family_namespace(family: &str) -> Namespace {
    Namespace::new(
        DeploymentId::try_from(Box::<str>::from("deployment")).expect("deployment"),
        TenantId::try_from(Box::<str>::from("tenant")).expect("tenant"),
        ProtocolName::try_from(Box::<str>::from(family)).expect("wallet family"),
        "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .expect("controller"),
    )
}

pub(crate) fn entity(id: &str) -> EntityId<String> {
    EntityId::new(id.to_owned())
}

pub(crate) fn command(original: &'static [u8]) -> CommandOffer {
    offer(FIRST, 8, original)
}

pub(crate) fn offer(
    generation: CommandGeneration,
    id: u128,
    original: &'static [u8],
) -> CommandOffer {
    let id = CommandId::new(
        generation,
        NonZeroU128::new(id).expect("positive command id"),
    );
    CommandOffer::new(
        OrdinaryCommandId::try_from(id).expect("ordinary id"),
        Bytes::from_static(original),
    )
}

#[derive(Debug, thiserror::Error)]
#[error("account policy rejected the command")]
pub(crate) struct Rejection(Box<u32>);

pub(crate) struct Wallet<Identity>(PhantomData<fn() -> Identity>);

impl<Identity: Id> Aggregate for Wallet<Identity> {
    type State = Counter;
    type Id = Identity;
    type Error = Rejection;
}

pub(crate) struct Command {
    kind: u8,
    initial: u16,
    observe: Arc<Observations>,
}

impl<Identity: Id> Handle<Command> for Wallet<Identity> {
    fn handle(prior: &Counter, command: Command) -> Result<Option<Events<Increment>>, Rejection> {
        command.observe.decisions.fetch_add(1, Ordering::Relaxed);
        match command.kind {
            1 => Ok(Some(Events::new(Increment))),
            4 if prior.0 == u32::from(command.initial) => Ok(Some(Events::new(Increment))),
            2 | 4 => Ok(None),
            _ => Err(Rejection(Box::new(13))),
        }
    }
}

#[derive(Default)]
pub(crate) struct Observations {
    decisions: AtomicUsize,
    encodes: AtomicUsize,
    encoded_at: AtomicUsize,
}

impl Observations {
    pub(crate) fn decisions(&self) -> usize {
        self.decisions.load(Ordering::Relaxed)
    }
    fn encodes(&self) -> usize {
        self.encodes.load(Ordering::Relaxed)
    }
}

pub(crate) type WalletModel = WalletFamily<String>;

pub(crate) struct WalletFamily<Identity> {
    identity: PhantomData<fn() -> Identity>,
    codec: Codec,
    pub(crate) observe: Arc<Observations>,
    results: ResultEncoding,
}

pub(crate) enum ResultEncoding {
    Enabled,
    Forbidden,
    Unreadable,
    PanickingReply,
}

pub(crate) struct WalletReply {
    value: Box<Cell<u32>>,
    panic_on_drop: Option<()>,
}

impl WalletReply {
    pub(crate) fn new(value: u32) -> Self {
        Self {
            value: Box::new(Cell::new(value)),
            panic_on_drop: None,
        }
    }

    pub(crate) fn get(&self) -> u32 {
        self.value.get()
    }
}

impl AsRef<Cell<u32>> for WalletReply {
    fn as_ref(&self) -> &Cell<u32> {
        self.value.as_ref()
    }
}

impl Drop for WalletReply {
    fn drop(&mut self) {
        assert!(self.panic_on_drop.is_none(), "losing model reply disposal");
    }
}

impl<Identity> WalletFamily<Identity> {
    pub(crate) fn new(observe: Arc<Observations>, results: ResultEncoding) -> Self {
        Self {
            identity: PhantomData,
            codec: Codec(Increment),
            observe,
            results,
        }
    }
}

impl<Identity> Default for WalletFamily<Identity> {
    fn default() -> Self {
        Self::new(Arc::default(), ResultEncoding::Enabled)
    }
}

impl<Identity: Id> Model for WalletFamily<Identity> {
    type Aggregate = Wallet<Identity>;
    type Command = Command;
    type Reply = WalletReply;
    type Codec = Codec;
    type Metadata = ();
    type VerifyError = Infallible;
    type UpcastError = Infallible;
    type CommandError = Malformed;
    type ResultError = Malformed;

    fn codec(&self) -> &Codec {
        &self.codec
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
    fn upcast<'event>(
        &self,
        event: EventMorsel<'event>,
    ) -> Result<EventMorsel<'event>, Infallible> {
        Ok(event)
    }

    fn decode_command(&self, original: &[u8]) -> Result<Command, Malformed> {
        let [1 | 2, kind @ 1..=4, high, low] = original else {
            return Err(Malformed);
        };
        Ok(Command {
            kind: *kind,
            initial: u16::from_be_bytes([*high, *low]),
            observe: Arc::clone(&self.observe),
        })
    }

    fn reply(&self, prior: &Counter, _: &[u8], _: Option<&Events<Increment>>) -> Self::Reply {
        let mut reply = WalletReply::new(prior.0 + 19);
        reply.panic_on_drop = matches!(self.results, ResultEncoding::PanickingReply).then_some(());
        reply
    }

    fn encode_result(
        &self,
        result: &Decision<Self::Reply, Rejection>,
    ) -> Result<CommandOutcome, Malformed> {
        self.observe.encodes.fetch_add(1, Ordering::Relaxed);
        assert!(
            !matches!(self.results, ResultEncoding::Forbidden),
            "omission never encodes a result"
        );
        let (tag, value, address) = match result {
            Decision::Changed(value) => (1, value.get(), ptr::from_ref(value.as_ref()) as usize),
            Decision::NoOp(value) => (2, value.get(), ptr::from_ref(value.as_ref()) as usize),
            Decision::Rejected(cause) => (3, *cause.0, ptr::from_ref(cause.0.as_ref()) as usize),
        };
        self.observe.encoded_at.store(address, Ordering::Relaxed);
        let mut bytes = vec![tag];
        bytes.extend_from_slice(&value.to_be_bytes());
        Ok(CommandOutcome {
            schema: SchemaVersion::INITIAL,
            payload: Payload::from_bytes(Bytes::from(bytes)).expect("bounded result"),
        })
    }

    fn decode_result(
        &self,
        record: &CommandOutcome,
    ) -> Result<Decision<Self::Reply, Rejection>, Malformed> {
        if matches!(self.results, ResultEncoding::Unreadable)
            || record.schema != SchemaVersion::INITIAL
        {
            return Err(Malformed);
        }
        let [tag, value @ ..] = record.payload.as_slice() else {
            return Err(Malformed);
        };
        let value = u32::from_be_bytes(value.try_into().map_err(|_length| Malformed)?);
        match tag {
            1 => Ok(Decision::Changed(WalletReply::new(value))),
            2 => Ok(Decision::NoOp(WalletReply::new(value))),
            3 if value == 13 => Ok(Decision::Rejected(Rejection(Box::new(value)))),
            _ => Err(Malformed),
        }
    }
}
