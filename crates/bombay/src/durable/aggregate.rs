//! The typed handle of one hosted aggregate Entity.

use core::fmt;
use core::marker::PhantomData;

use mnesis::Version;
use mnesis_store::StreamKey;

use crate::entity::EntityId;

use super::family_port::FamilyHandle;
use super::job::receipt::JobReceiptKey;
use super::mnesis_port::IdOf;
use super::{DurableRequest, Hosted, HostingEpoch, OrdinaryCommandId, Resolution, VersionedState};

pub use commands::{Handled, Recorded};
pub use error::{EntityError, Uncertainty};
pub use forward::{RoutedAggregate, RoutedCommand};

pub(crate) use forward::{list_aggregate_command, wire_family};

mod commands;
mod error;
mod forward;

/// [`EntityRef`] and [`Entities`](super::Entities) access that runs commands and
/// controls the Entity's lifecycle. The default.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadWrite;

/// [`EntityRef`] and [`Entities`](super::Entities) access that only observes:
/// commands, recovery, activation and retirement do not compile.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadOnly;

/// One aggregate Entity, addressed by its ID.
///
/// Every call runs inside the Entity's single-writer actor: commands to one
/// ID are serialized, commands to different IDs run concurrently. Obtain it
/// from [`Entities::get`](super::Entities::get) after registering the family on
/// [`OpenApp::entity`](crate::OpenApp::entity).
///
/// `Access` is [`ReadWrite`] or [`ReadOnly`]. [`read_only`](Self::read_only)
/// gives up command and lifecycle authority; nothing gives it back.
pub struct EntityRef<A: Hosted, Access = ReadWrite> {
    pub(super) family: FamilyHandle<A>,
    pub(super) id: EntityId<IdOf<A>>,
    access: PhantomData<fn() -> Access>,
}

/// An [`EntityRef`] that can only observe its Entity.
///
/// Reads run in the Entity's actor like any other call, so a read can host an
/// idle Entity; it never writes to the store and never takes a writer epoch.
pub type ReadOnlyEntityRef<A> = EntityRef<A, ReadOnly>;

/// The identity under which a call submits its write.
pub(crate) enum SubmittedIdentity {
    Ordinary(OrdinaryCommandId),
    JobDelivery(JobReceiptKey),
    SagaReaction {
        origin_stream: StreamKey,
        origin_version: Version,
    },
}

impl<A: Hosted, Access> EntityRef<A, Access> {
    pub(super) const fn new(family: FamilyHandle<A>, id: EntityId<IdOf<A>>) -> Self {
        Self {
            family,
            id,
            access: PhantomData,
        }
    }

    /// This Entity without command or lifecycle authority.
    #[must_use]
    pub fn read_only(&self) -> ReadOnlyEntityRef<A> {
        EntityRef::new(self.family.clone(), self.id.clone())
    }

    /// Return the [`HostingEpoch`] currently held by this Entity's active writer, or `None`
    /// if cold or passivated. Never writes and never acquires a new epoch.
    ///
    /// # Errors
    /// Returns the directory/actor call refusal if the Entity cannot be queried.
    pub async fn hosting_epoch(&self) -> Result<Option<HostingEpoch>, EntityError<A>> {
        match self.request(DurableRequest::HostingEpoch).await? {
            Resolution::HostingEpoch(epoch) => Ok(epoch),
            other => Err(EntityError::stopped(other, None)),
        }
    }

    /// The Entity's current state, read under its loaded writer's fence or
    /// replayed privately when cold. Never writes.
    ///
    /// # Errors
    /// Returns the exact refusal or store evidence.
    pub async fn state(&self) -> Result<A::State, EntityError<A>> {
        self.read().await.map(|read| read.state)
    }

    /// The Entity's current state and the stream version it was read at, both
    /// from one turn: no command can commit between the two. Never writes.
    ///
    /// # Errors
    /// As [`state`](Self::state).
    pub async fn read(&self) -> Result<VersionedState<A::State>, EntityError<A>> {
        match self.request(DurableRequest::Read).await? {
            Resolution::Current(read) => Ok(read),
            other => Err(EntityError::stopped(other, None)),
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
    pub async fn version(&self) -> Result<Option<Version>, EntityError<A>> {
        match self.request(DurableRequest::Version).await? {
            Resolution::Version(version) => Ok(version),
            other => Err(EntityError::stopped(other, None)),
        }
    }

    async fn request(&self, request: DurableRequest<A>) -> Result<Resolution<A>, EntityError<A>> {
        self.family.dispatch().call(&self.id, request).await
    }
}

impl<A: Hosted, Access> Clone for EntityRef<A, Access> {
    fn clone(&self) -> Self {
        Self {
            family: self.family.clone(),
            id: self.id.clone(),
            access: PhantomData,
        }
    }
}

impl<A: Hosted, Access> fmt::Debug for EntityRef<A, Access> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EntityRef")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
