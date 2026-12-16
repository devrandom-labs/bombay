//! Source-side planned-migration quiescence of one hosted aggregate (`FAIL-07`).

use core::error::Error;

use mnesis::Version;
use mnesis_store::inbox::PolicyInbox;

use crate::domain::durable::StreamVersion;
use crate::domain::placement::{
    MigrationCutover, MigrationImage, MigrationStartRefusal, Quiescence, QuiescenceProgress,
    QuiescenceRefusal,
};
use crate::entity::durable::BarrierPending;
use crate::ports::placement::{
    MigrationAuthorityPort, MigrationPortError, PlacementAuthorityPort, QuiescedImage, SourceFreeze,
};

use super::aggregate::EntityRef;
use super::mnesis_port::{IdOf, Streams};
use super::namespace::ScopeError;
use super::placement::Assignments;
use super::{DurabilityMode, EventCodec, Hosted, ledger};

/// Why [`EntityRef::quiesce`] did not record a quiesced image. Every refusal leaves the source
/// frozen; only the authority's `abort` reopens it.
#[must_use]
#[derive(Debug, thiserror::Error)]
pub enum QuiesceError<StoreError, ScopeCause, AuthorityCause>
where
    StoreError: Error + Send + Sync + 'static,
    ScopeCause: Error + Send + Sync + 'static,
    AuthorityCause: Error + Send + Sync + 'static,
{
    #[error("the family stores without an assigned authority")]
    NotAssigned,
    #[error("this host does not hold the frozen source scope")]
    NotSource,
    #[error("the authority does not show this freeze as the active attempt")]
    NotFrozen,
    #[error("resolving the entity's placement scope failed")]
    Scope(#[source] ScopeError<ScopeCause>),
    #[error("the migration attempt cannot start: {0:?}")]
    Start(MigrationStartRefusal),
    #[error("the source gate refused quiescence: {0:?}")]
    Quiescence(QuiescenceRefusal),
    #[error("the ordered barrier did not settle: {0:?}")]
    Unsettled(BarrierPending),
    #[error("reading the final stream head failed")]
    Head(#[source] StoreError),
    #[error(transparent)]
    Authority(#[from] MigrationPortError<AuthorityCause>),
}

type QuiesceErrorOf<Backend, A, Authority> = QuiesceError<
    <Backend as mnesis_store::RawEventStore>::Error,
    <Authority as Assignments<IdOf<A>>>::Error,
    <Authority as PlacementAuthorityPort>::Error,
>;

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

impl<A, Backend, Codec, Authority> EntityRef<A, Backend, Codec, Authority>
where
    A: Hosted,
    Backend: PolicyInbox + 'static,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>> + MigrationAuthorityPort,
{
    /// Settle every turn admitted before `freeze`, capture the final stream version (a lower
    /// bound) and record it with the authority (`FAIL-07`). Never retires or activates the actor.
    ///
    /// While the attempt stays active over a live source, a retry after a lost acknowledgement,
    /// or after a later uncertain write raised the head, returns the recorded image (`MIG-02`).
    /// Once the attempt ended or the source lease lapsed, read
    /// [`MigrationAuthorityPort::migration`] or call [`MigrationAuthorityPort::abort`] instead.
    ///
    /// # Errors
    /// In order: [`QuiesceError::NotAssigned`] for a family without an assigned authority;
    /// [`QuiesceError::NotSource`] or [`QuiesceError::Scope`] when this host does not hold
    /// `freeze.source()`; [`QuiesceError::NotFrozen`] or [`QuiesceError::Start`] when the
    /// authority does not show `freeze` active over a live source; [`QuiesceError::Unsettled`]
    /// when the barrier has not settled; [`QuiesceError::Head`] when the store head cannot be
    /// read; and the domain or authority refusal of the record, including a source lease that
    /// lapsed after the barrier ([`MigrationPortError::Refused`]).
    pub async fn quiesce(
        &self,
        freeze: &SourceFreeze,
    ) -> Result<QuiescedImage, QuiesceErrorOf<Backend, A, Authority>> {
        let Streams::Shared {
            mode: DurabilityMode::Assigned(assigned),
            ..
        } = &self.port.family.streams
        else {
            return Err(QuiesceError::NotAssigned);
        };
        let authority = &assigned.authority;
        let source = freeze.source();
        let Some(host) = self.family.host_identity() else {
            return Err(QuiesceError::NotSource);
        };
        if host.holder != source.holder || host.deployment != source.scope.deployment {
            return Err(QuiesceError::NotSource);
        }
        let scope = self
            .port
            .placement_scope(&self.id)
            .map_err(QuiesceError::Scope)?;
        if scope != source.scope {
            return Err(QuiesceError::NotSource);
        }

        let read = PlacementAuthorityPort::observe(authority, &scope)
            .await
            .map_err(MigrationPortError::from)?;
        if read.freeze() != Some(freeze) {
            return Err(QuiesceError::NotFrozen);
        }
        let cutover =
            MigrationCutover::begin(freeze.attempt(), &read.view()).map_err(QuiesceError::Start)?;

        self.family
            .barrier(&self.id)
            .await
            .map_err(QuiesceError::Unsettled)?;

        let stream = self.port.stream_key(&self.id);
        let head = ledger::read_policy(self.port.family.store.raw(), &stream, None)
            .await
            .map_err(QuiesceError::Head)?
            .head;
        let recovery = stream_version(head);

        let read = PlacementAuthorityPort::observe(authority, &scope)
            .await
            .map_err(MigrationPortError::from)?;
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
        Ok(authority.record_quiescence(freeze, recovery).await?)
    }
}

#[cfg(test)]
#[path = "../../tests/durable_whitebox/migration.rs"]
mod tests;
