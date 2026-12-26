//! Source-side planned-migration quiescence of one hosted aggregate (`FAIL-07`).

use core::error::Error;
use core::future::{Future, ready};

use mnesis::Version;
use mnesis_store::inbox::PolicyInbox;

use crate::domain::durable::StreamVersion;
use crate::domain::placement::{
    MigrationCutover, MigrationImage, MigrationStartRefusal, Quiescence, QuiescenceProgress,
    QuiescenceRefusal,
};
use crate::entity::EntityId;
use crate::entity::durable::BarrierPending;
use crate::ports::placement::{
    MigrationAuthorityPort, MigrationPortError, PlacementAuthorityPort, PlacementPortError,
    QuiescedImage, SourceFreeze,
};

use super::aggregate::EntityRef;
use super::error_cause::SharedError;
use super::family_port::HostedFamily;
use super::mnesis_port::{IdOf, Streams};
use super::namespace::ScopeError;
use super::placement::Assignments;
use super::replay::SnapshotPolicy;
use super::{DurabilityMode, EventCodec, Hosted, ledger};

/// The [`StoreConfig`](super::StoreConfig) migration mode of a store whose authority cannot
/// migrate Entities. The default: [`EntityRef::quiesce`] returns
/// [`QuiesceError::MigrationUnsupported`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NoMigration;

/// The [`StoreConfig`](super::StoreConfig) migration mode selected by
/// [`with_migration`](super::StoreConfig::with_migration): [`EntityRef::quiesce`] records its
/// image with the store's [`MigrationAuthorityPort`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WithMigration;

/// How a store's migration mode quiesces one Entity. Sealed by crate visibility:
/// [`NoMigration`] and [`WithMigration`] are the only modes.
pub(crate) trait MigrationSupport<Authority>: Sized + Send + Sync + 'static {
    fn quiesce<Backend, A, Codec, Snap>(
        family: &HostedFamily<Backend, A, Codec, Authority, Snap, Self>,
        id: &EntityId<IdOf<A>>,
        freeze: &SourceFreeze,
    ) -> impl Future<Output = Result<QuiescedImage, QuiesceError>> + Send
    where
        Backend: PolicyInbox + 'static,
        A: Hosted,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Snap: SnapshotPolicy<Backend, A, Codec>;
}

impl<Authority> MigrationSupport<Authority> for NoMigration {
    fn quiesce<Backend, A, Codec, Snap>(
        _family: &HostedFamily<Backend, A, Codec, Authority, Snap, Self>,
        _id: &EntityId<IdOf<A>>,
        _freeze: &SourceFreeze,
    ) -> impl Future<Output = Result<QuiescedImage, QuiesceError>> + Send
    where
        Backend: PolicyInbox + 'static,
        A: Hosted,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Snap: SnapshotPolicy<Backend, A, Codec>,
    {
        ready(Err(QuiesceError::MigrationUnsupported))
    }
}

impl<Authority: MigrationAuthorityPort> MigrationSupport<Authority> for WithMigration {
    fn quiesce<Backend, A, Codec, Snap>(
        family: &HostedFamily<Backend, A, Codec, Authority, Snap, Self>,
        id: &EntityId<IdOf<A>>,
        freeze: &SourceFreeze,
    ) -> impl Future<Output = Result<QuiescedImage, QuiesceError>> + Send
    where
        Backend: PolicyInbox + 'static,
        A: Hosted,
        Codec: EventCodec<A>,
        Authority: Assignments<IdOf<A>>,
        Snap: SnapshotPolicy<Backend, A, Codec>,
    {
        quiesce(family, id, freeze)
    }
}

/// Why [`EntityRef::quiesce`] did not record a quiesced image. Every refusal leaves the source
/// frozen; only the authority's `abort` reopens it.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum QuiesceError {
    #[error("the store was not configured with a migration authority")]
    MigrationUnsupported,
    #[error("the family stores without an assigned authority")]
    NotAssigned,
    #[error("this host does not hold the frozen source scope")]
    NotSource,
    #[error("the authority does not show this freeze as the active attempt")]
    NotFrozen,
    #[error("resolving the entity's placement scope failed")]
    Scope(#[source] ScopeError<SharedError>),
    #[error("the migration attempt cannot start: {0:?}")]
    Start(MigrationStartRefusal),
    #[error("the source gate refused quiescence: {0:?}")]
    Quiescence(QuiescenceRefusal),
    #[error("the ordered barrier did not settle: {0:?}")]
    Unsettled(BarrierPending),
    #[error("reading the final stream head failed")]
    Head(#[source] SharedError),
    #[error(transparent)]
    Authority(#[from] MigrationPortError<SharedError>),
}

impl QuiesceError {
    fn placement<Cause: Error + Send + Sync + 'static>(error: PlacementPortError<Cause>) -> Self {
        Self::Authority(MigrationPortError::Placement(shared_placement(error)))
    }

    fn migration<Cause: Error + Send + Sync + 'static>(error: MigrationPortError<Cause>) -> Self {
        Self::Authority(match error {
            MigrationPortError::Refused(refusal) => MigrationPortError::Refused(refusal),
            MigrationPortError::Placement(cause) => {
                MigrationPortError::Placement(shared_placement(cause))
            }
        })
    }
}

fn shared_placement<Cause: Error + Send + Sync + 'static>(
    error: PlacementPortError<Cause>,
) -> PlacementPortError<SharedError> {
    match error {
        PlacementPortError::Membership(refusal) => PlacementPortError::Membership(refusal),
        PlacementPortError::Refused(refusal) => PlacementPortError::Refused(refusal),
        PlacementPortError::Fence(refusal) => PlacementPortError::Fence(refusal),
        PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
        PlacementPortError::Unavailable(cause) => {
            PlacementPortError::Unavailable(SharedError::new(cause))
        }
        PlacementPortError::Uncertain(cause) => {
            PlacementPortError::Uncertain(SharedError::new(cause))
        }
    }
}

/// The stream version of a store head: an empty stream is [`StreamVersion::EMPTY`].
pub(crate) const fn stream_version(head: Option<Version>) -> StreamVersion {
    match head {
        Some(version) => StreamVersion::new(version.as_u64()),
        None => StreamVersion::EMPTY,
    }
}

/// The store head of a stream version, inverting [`stream_version`].
pub(crate) const fn stream_head(version: StreamVersion) -> Option<Version> {
    Version::new(version.get())
}

impl<A: Hosted> EntityRef<A> {
    /// Settle every turn admitted before `freeze`, capture the final stream version (a lower
    /// bound) and record it with the authority (`FAIL-07`). Never retires or activates the actor.
    ///
    /// While the attempt stays active over a live source, a retry after a lost acknowledgement,
    /// or after a later uncertain write raised the head, returns the recorded image (`MIG-02`).
    /// Once the attempt ended or the source lease lapsed, read
    /// [`MigrationAuthorityPort::migration`] or call [`MigrationAuthorityPort::abort`] instead.
    ///
    /// # Errors
    /// In order: [`QuiesceError::MigrationUnsupported`] for a store configured without
    /// [`with_migration`](super::StoreConfig::with_migration); [`QuiesceError::NotAssigned`]
    /// for a family without an assigned authority;
    /// [`QuiesceError::NotSource`] or [`QuiesceError::Scope`] when this host does not hold
    /// `freeze.source()`; [`QuiesceError::NotFrozen`] or [`QuiesceError::Start`] when the
    /// authority does not show `freeze` active over a live source; [`QuiesceError::Unsettled`]
    /// when the barrier has not settled; [`QuiesceError::Head`] when the store head cannot be
    /// read; and the domain or authority refusal of the record, including a source lease that
    /// lapsed after the barrier ([`MigrationPortError::Refused`]).
    pub async fn quiesce(&self, freeze: &SourceFreeze) -> Result<QuiescedImage, QuiesceError> {
        self.family.dispatch().quiesce(&self.id, freeze).await
    }
}

async fn quiesce<Backend, A, Codec, Authority, Snap>(
    family: &HostedFamily<Backend, A, Codec, Authority, Snap, WithMigration>,
    id: &EntityId<IdOf<A>>,
    freeze: &SourceFreeze,
) -> Result<QuiescedImage, QuiesceError>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>> + MigrationAuthorityPort,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    let HostedFamily { entities, port, .. } = family;
    let Streams::Shared {
        mode: DurabilityMode::Assigned(assigned),
        ..
    } = &port.family.streams
    else {
        return Err(QuiesceError::NotAssigned);
    };
    let authority = &assigned.authority;
    let source = freeze.source();
    let Some(host) = entities.host_identity() else {
        return Err(QuiesceError::NotSource);
    };
    if host.holder != source.holder || host.deployment != source.scope.deployment {
        return Err(QuiesceError::NotSource);
    }
    let scope = port.placement_scope(id).map_err(QuiesceError::Scope)?;
    if scope != source.scope {
        return Err(QuiesceError::NotSource);
    }

    let read = PlacementAuthorityPort::observe(authority, &scope)
        .await
        .map_err(QuiesceError::placement)?;
    if read.freeze() != Some(freeze) {
        return Err(QuiesceError::NotFrozen);
    }
    let cutover =
        MigrationCutover::begin(freeze.attempt(), &read.view()).map_err(QuiesceError::Start)?;

    entities
        .barrier(id)
        .await
        .map_err(QuiesceError::Unsettled)?;

    let stream = port.stream_key(id);
    let head = ledger::read_policy(port.family.store.raw(), &stream, None)
        .await
        .map_err(|cause| QuiesceError::Head(SharedError::new(cause)))?
        .head;
    let recovery = stream_version(head);

    let read = PlacementAuthorityPort::observe(authority, &scope)
        .await
        .map_err(QuiesceError::placement)?;
    let _settled = cutover
        .quiesce(Quiescence {
            attempt: freeze.attempt(),
            gate: read.source_gate(),
            commands: QuiescenceProgress::Settled,
            // A durable actor owns no observations; its relay and dispatcher checkpoints
            // run outside the mailbox and stay fenced by the store epoch (Decision 6).
            observations: QuiescenceProgress::Settled,
            image: MigrationImage::Durable { version: recovery },
        })
        .map_err(QuiesceError::Quiescence)?;
    authority
        .record_quiescence(freeze, recovery)
        .await
        .map_err(QuiesceError::migration)
}

#[cfg(test)]
#[path = "../../tests/durable_whitebox/migration.rs"]
mod tests;
