//! The typed handle of one hosted aggregate Entity.

use core::convert::Infallible;
use core::fmt;
use core::marker::PhantomData;

use mnesis::Version;
use mnesis_store::JsonCodec;
use mnesis_store::inbox::PolicyInbox;

use crate::address::ApplicationAddresses;
use crate::entity::durable::{Answer, DurableCall, DurableEntity, Interruption};
use crate::entity::{AdmissionFailure, Entities, EntityId, EntityRef as Slot};
use crate::interface::call_target;
use crate::local::reply::{ApplicationCallRefusal, CallError};
use crate::ports::outbox::OwnedDeliveryToken;
use crate::ports::reminder::OwnedReminderToken;

use super::mnesis_port::{IdOf, Mnesis, ResolutionOf};
use super::placement::Assignments;
use super::replay::{NoSnapshots, SnapshotPolicy};
use super::{
    DurableRequest, EventCodec, Hosted, HostingEpoch, OrdinaryCommandId, Resolution, VersionedState,
};

pub use commands::{Handled, OutboxDelivery, Recorded};
pub use error::{EntityError, Uncertainty};

mod commands;
mod error;

/// [`EntityRef`] and [`Entities`](super::Entities) access that runs commands and
/// controls the Entity's lifecycle. The default.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadWrite;

/// [`EntityRef`] and [`Entities`](super::Entities) access that only observes:
/// commands, recovery, activation and retirement do not compile.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadOnly;

pub(crate) type Hosting<Backend, A, Codec, Authority, Snap = NoSnapshots> =
    DurableEntity<Mnesis<Backend, A, Codec, Authority, Snap>>;

/// One aggregate Entity, addressed by its ID.
///
/// Every call runs inside the Entity's single-writer actor: commands to one
/// ID are serialized, commands to different IDs run concurrently. Obtain it
/// from [`RunningApp::entity`](crate::RunningApp::entity).
///
/// `Access` is [`ReadWrite`] or [`ReadOnly`]. [`read_only`](Self::read_only)
/// gives up command and lifecycle authority; nothing gives it back.
#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
pub struct EntityRef<
    A,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Snap = NoSnapshots,
    Access = ReadWrite,
> where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(super) family: Entities<Hosting<Backend, A, Codec, Authority, Snap>>,
    slot: Slot<Hosting<Backend, A, Codec, Authority, Snap>>,
    pub(super) port: Mnesis<Backend, A, Codec, Authority, Snap>,
    pub(super) id: EntityId<IdOf<A>>,
    allocations: ApplicationAddresses,
    access: PhantomData<fn() -> Access>,
}

/// An [`EntityRef`] that can only observe its Entity.
///
/// Reads run in the Entity's actor like any other call, so a read can host an
/// idle Entity; it never writes to the store and never takes a writer epoch.
pub type ReadOnlyEntityRef<
    A,
    Backend,
    Codec = JsonCodec,
    Authority = Infallible,
    Snap = NoSnapshots,
> = EntityRef<A, Backend, Codec, Authority, Snap, ReadOnly>;

enum SubmittedIdentity {
    Ordinary(OrdinaryCommandId),
    OutboxDelivery(Box<OwnedDeliveryToken>),
    ReminderDelivery(Box<OwnedReminderToken>),
}

type Failed<Backend, A, Codec, Authority> = EntityError<Backend, A, Codec, Authority>;

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access>
    EntityRef<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(crate) fn new(
        family: Entities<Hosting<Backend, A, Codec, Authority, Snap>>,
        port: Mnesis<Backend, A, Codec, Authority, Snap>,
        id: EntityId<IdOf<A>>,
        allocations: ApplicationAddresses,
    ) -> Self {
        Self {
            slot: family.entity(id.get().clone()),
            family,
            port,
            id,
            allocations,
            access: PhantomData,
        }
    }

    /// This Entity without command or lifecycle authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyEntityRef<A, Backend, Codec, Authority, Snap> {
        EntityRef::new(
            self.family.clone(),
            self.port.clone(),
            self.id.clone(),
            self.allocations.clone(),
        )
    }

    /// Return the [`HostingEpoch`] currently held by this Entity's active writer, or `None`
    /// if cold or passivated. Never writes and never acquires a new epoch.
    ///
    /// # Errors
    /// Returns the directory/actor call refusal if the Entity cannot be queried.
    pub async fn hosting_epoch(
        &self,
    ) -> Result<Option<HostingEpoch>, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::HostingEpoch, None).await? {
            Resolution::HostingEpoch(epoch) => Ok(epoch),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// The Entity's current state, read under its loaded writer's fence or
    /// replayed privately when cold. Never writes.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn state(&self) -> Result<A::State, Failed<Backend, A, Codec, Authority>> {
        self.read().await.map(|read| read.state)
    }

    /// The Entity's current state and the stream version it was read at, both
    /// from one turn: no command can commit between the two. Never writes.
    ///
    /// # Errors
    /// As [`state`](Self::state).
    pub async fn read(
        &self,
    ) -> Result<VersionedState<A::State>, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::Read, None).await? {
            Resolution::Current(read) => Ok(read),
            other => Err(Self::stopped(other, None)),
        }
    }

    /// The Entity's current stream version, or `None` for a pristine stream.
    ///
    /// A cold Entity answers from the store's stream head without replaying
    /// events; an Entity with an active writer answers under its fence. Never
    /// writes. Use [`read`](Self::read) for a version that matches a state.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence. A cold answer decodes no
    /// event, so it does not detect a stream that [`state`](Self::state) cannot replay.
    pub async fn version(&self) -> Result<Option<Version>, Failed<Backend, A, Codec, Authority>> {
        match self.request(DurableRequest::Version, None).await? {
            Resolution::Version(version) => Ok(version),
            other => Err(Self::stopped(other, None)),
        }
    }

    fn stopped(
        resolution: ResolutionOf<Backend, A, Codec, Authority>,
        command: Option<SubmittedIdentity>,
    ) -> Failed<Backend, A, Codec, Authority> {
        match (resolution, command) {
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::Ordinary(command))) => {
                EntityError::Uncertain {
                    command,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::OutboxDelivery(token))) => {
                EntityError::UncertainDelivery {
                    token,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::Uncertain(cause), Some(SubmittedIdentity::ReminderDelivery(token))) => {
                EntityError::UncertainReminder {
                    token,
                    cause: Uncertainty::Store(cause),
                }
            }
            (Resolution::WriterNotActive { observed }, _) => {
                EntityError::WriterNotActive { observed }
            }
            (Resolution::ReminderRefused(refusal), _) => EntityError::ReminderRefused(refusal),
            (Resolution::Advance(cause), _) => EntityError::Advance(cause),
            (Resolution::StorePoisoned, _) => EntityError::StorePoisoned,
            (other, _) => EntityError::Store(Box::new(other)),
        }
    }

    async fn request(
        &self,
        request: DurableRequest<A>,
        command: Option<SubmittedIdentity>,
    ) -> Result<ResolutionOf<Backend, A, Codec, Authority>, Failed<Backend, A, Codec, Authority>>
    {
        let answer = call_target(&self.allocations, &self.slot, |reply| {
            DurableCall::new(request, reply)
        })
        .await;
        match answer {
            Ok(Answer::Outcome(resolution)) => Ok(resolution),
            Ok(Answer::Busy(_)) => Err(EntityError::Busy),
            Ok(Answer::Interrupted(Interruption::BeforeSubmission(cause))) => {
                Err(EntityError::Interrupted(cause))
            }
            Ok(Answer::Interrupted(Interruption::Uncertain(cause))) => Err(match command {
                Some(SubmittedIdentity::Ordinary(command)) => EntityError::Uncertain {
                    command,
                    cause: Uncertainty::Interrupted(cause),
                },
                Some(SubmittedIdentity::OutboxDelivery(token)) => EntityError::UncertainDelivery {
                    token,
                    cause: Uncertainty::Interrupted(cause),
                },
                Some(SubmittedIdentity::ReminderDelivery(token)) => {
                    EntityError::UncertainReminder {
                        token,
                        cause: Uncertainty::Interrupted(cause),
                    }
                }
                None => EntityError::Interrupted(cause),
            }),
            Err(CallError::Refused(ApplicationCallRefusal::Allocation { cause, .. })) => {
                Err(EntityError::Allocation(cause))
            }
            Err(CallError::Refused(ApplicationCallRefusal::Admission(refusal))) => {
                Err(match refusal {
                    AdmissionFailure::Refused { reason, .. } => EntityError::Refused(reason),
                    AdmissionFailure::ActivationIdsExhausted(_) => {
                        EntityError::ActivationIdsExhausted
                    }
                    AdmissionFailure::DispatchIdsExhausted(_) => EntityError::DispatchIdsExhausted,
                })
            }
            Err(CallError::Declined) => Err(EntityError::Declined),
            Err(CallError::Uncertain(never)) => match never {},
        }
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access> Clone
    for EntityRef<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    fn clone(&self) -> Self {
        Self {
            family: self.family.clone(),
            slot: self.slot.clone(),
            port: self.port.clone(),
            id: self.id.clone(),
            allocations: self.allocations.clone(),
            access: PhantomData,
        }
    }
}

#[allow(
    private_bounds,
    reason = "snapshot policy implementations are sealed inside bombay::durable"
)]
impl<A, Backend, Codec, Authority, Snap, Access> fmt::Debug
    for EntityRef<A, Backend, Codec, Authority, Snap, Access>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EntityRef")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
