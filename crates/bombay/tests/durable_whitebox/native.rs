//! The public Entity path with the actual Mnesis aggregate and inbox adapters.

use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::{NonZeroU64, NonZeroU128};
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use mnesis::{Aggregate, Events, Handle, Id};
use mnesis_store::Store;
use mnesis_store::bytes::Bytes;

use crate::entity::EntityId;
use crate::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};

use super::super::family_port::ErasedCommand;
use super::super::mnesis_port::{Assigned, FamilyPort, Mnesis, Streams};
use super::super::replay::NoSnapshots;
use super::super::{
    AssignedKeys, CommandGeneration, CommandId, CommandOffer, DurabilityMode, DurableRequest,
    Namespace, NoMigration, OrdinaryCommandId, Typed, WithMigration,
};
use super::{Codec, Counter, Increment};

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
pub(crate) struct Rejection(pub(crate) Box<u32>);

pub(crate) struct Wallet<Identity>(PhantomData<fn() -> Identity>);

impl<Identity: Id> Aggregate for Wallet<Identity> {
    type State = Counter;
    type Id = Identity;
    type Error = Rejection;
}

/// The typed command a fixture offer's canonical bytes stand for.
pub(crate) struct Command {
    kind: u8,
    initial: u16,
    observe: Arc<Observations>,
}

impl Command {
    /// Decide what `original` names: `[_, 1, ..]` changes, `[_, 2, ..]` is a
    /// no-op, `[_, 3, ..]` is refused and `[_, 4, high, low]` changes only
    /// from the counter value `high:low`.
    pub(crate) fn of(original: &[u8], observe: &Arc<Observations>) -> Self {
        let [1 | 2, kind @ 1..=4, high, low] = original else {
            panic!("fixture command bytes are [1 | 2, 1..=4, high, low]");
        };
        Self {
            kind: *kind,
            initial: u16::from_be_bytes([*high, *low]),
            observe: Arc::clone(observe),
        }
    }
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
}

impl Observations {
    pub(crate) fn decisions(&self) -> usize {
        self.decisions.load(Ordering::Relaxed)
    }
}

/// Decide and commit the command `offer`'s bytes name.
pub(crate) fn execute<Identity: Id>(
    offer: CommandOffer,
    observe: &Arc<Observations>,
) -> DurableRequest<Wallet<Identity>> {
    let command = Command::of(offer.original(), observe);
    DurableRequest::Execute {
        offer,
        command: ErasedCommand::new(Typed::<Command, 0>(command)),
    }
}

pub(crate) type WalletPort<
    Backend,
    Identity = String,
    Authority = Infallible,
    Migration = NoMigration,
> = Mnesis<Backend, Wallet<Identity>, Codec, Authority, NoSnapshots, Migration>;

fn hosted<Backend, Identity: Id, Authority, Migration>(
    store: Store<Backend>,
    streams: Streams<Authority>,
) -> WalletPort<Backend, Identity, Authority, Migration> {
    Mnesis::hosted(Arc::new(FamilyPort {
        store,
        codec: Arc::new(Codec(Increment)),
        streams,
        fault_monitor: Arc::new(crate::durable::fault_escalation::StoreFaultMonitor::new(
            crate::durable::StoreFaultEscalation::default(),
        )),
        migration: PhantomData,
    }))
}

/// A store dedicated to wallets: each ID's bytes are its stream key.
pub(crate) fn local<Backend, Identity: Id>(store: Store<Backend>) -> WalletPort<Backend, Identity> {
    hosted(store, Streams::Dedicated)
}

/// A shared store this host alone writes under `namespace`.
pub(crate) fn scoped_local<Backend>(
    store: Store<Backend>,
    namespace: Namespace,
) -> WalletPort<Backend> {
    hosted(
        store,
        Streams::Shared {
            namespace,
            mode: DurabilityMode::Local,
        },
    )
}

/// A shared store whose writer `authority` assigns.
pub(crate) fn assigned<Backend, Identity: Id, Authority>(
    store: Store<Backend>,
    namespace: Namespace,
    authority: Authority,
    keys: AssignedKeys,
) -> WalletPort<Backend, Identity, Authority> {
    hosted(
        store,
        Streams::Shared {
            namespace,
            mode: DurabilityMode::Assigned(Assigned::new(authority, keys)),
        },
    )
}

/// A shared store whose writer `authority` assigns and migrates between hosts.
pub(crate) fn migratable<Backend, Identity: Id, Authority>(
    store: Store<Backend>,
    namespace: Namespace,
    authority: Authority,
    keys: AssignedKeys,
) -> WalletPort<Backend, Identity, Authority, WithMigration> {
    hosted(
        store,
        Streams::Shared {
            namespace,
            mode: DurabilityMode::Assigned(Assigned::new(authority, keys)),
        },
    )
}
