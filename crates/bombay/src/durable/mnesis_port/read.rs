//! Point, state and version reads of one hosted aggregate. Nothing here
//! writes, except opening the first window for an inbound outbox delivery.

use std::sync::Arc;

use mnesis::AggregateRoot;
use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandLookup, PolicyInbox, PolicyRead};

use crate::entity::{EntityId, Scans};

use super::super::command::PrepareError;
use super::super::ledger::{self, Point};
use super::super::placement::Assignments;
use super::super::replay::{self, ReplayError, SnapshotPolicy};
use super::super::{EventCodec, Hosted, HostingEpoch, VersionedState};
use super::{
    Cache, FIRST_GENERATION, Fresh, IdOf, Mnesis, Offer, ProgressOf, Resolution, ResolutionOf, Run,
    RunOf, RunPointMode, Session, Writer,
};

impl<Backend, A, Codec, Authority, Snap> Mnesis<Backend, A, Codec, Authority, Snap>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(in crate::durable) async fn read_run_point(
        &self,
        stream: &StreamKey,
        offer: &Offer<'_>,
        mode: RunPointMode,
    ) -> Result<Point<Backend::AllPosition>, ResolutionOf<Backend, A, Codec, Authority>> {
        let point = self.point(stream, offer.key).await?;
        let is_pristine = !matches!(mode, RunPointMode::Loaded)
            && point.policy.is_none()
            && point.epoch.is_none()
            && point.head.is_none()
            && matches!(point.lookup, CommandLookup::Missing);
        if !is_pristine {
            return Ok(point);
        }
        if offer.command.is_outbox_delivery() {
            return match mode {
                RunPointMode::InspectUnloaded => Err(Resolution::Missing),
                RunPointMode::ExecuteUnloaded => {
                    ledger::open_initial(self.family.store.raw(), stream, FIRST_GENERATION)
                        .await
                        .map_err(Resolution::Advance)?;
                    self.point(stream, offer.key).await
                }
                RunPointMode::Loaded => Ok(point),
            };
        }
        if offer.command.is_reminder_delivery() && matches!(mode, RunPointMode::InspectUnloaded) {
            return Err(Resolution::Missing);
        }
        Ok(point)
    }

    /// Read the current state and its version under the loaded writer's fence, or
    /// replay a private root when this activation has not written yet. Never writes.
    pub(super) async fn current(
        &self,
        session: &mut Session<A, Codec>,
        progress: &ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Session { id, stream, writer } = session;
        let observed = match self.observe(id, stream, progress).await {
            Ok(observed) => observed,
            Err(result) => return Run::Done(result),
        };
        if let Some(writer) = writer {
            return match self
                .fenced_root(writer, id, stream, &observed, &progress.scans)
                .await
            {
                Ok(root) => Self::versioned_state(root),
                Err(run) => run,
            };
        }
        match replay::replay_with_snapshot(
            &self.family.store,
            &self.family.codec,
            id.get().clone(),
            stream,
            observed.head,
            &self.snapshots,
            &progress.scans,
        )
        .await
        {
            Ok(root) => Self::versioned_state(&root),
            Err(ReplayError::Read { stream, cause }) => {
                Run::Done(Resolution::ReplayRead { stream, cause })
            }
            Err(ReplayError::Quarantined(record)) => {
                Run::Done(Resolution::Quarantined(Arc::new(record)))
            }
        }
    }

    /// Read the current version under the loaded writer's fence, or the store's
    /// stream head, without replaying, when this activation has not written yet.
    /// Never writes.
    pub(super) async fn version(
        &self,
        session: &mut Session<A, Codec>,
        progress: &ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Session { id, stream, writer } = session;
        let observed = match self.observe(id, stream, progress).await {
            Ok(observed) => observed,
            Err(result) => return Run::Done(result),
        };
        let Some(writer) = writer else {
            return Run::Done(Resolution::Version(observed.head));
        };
        match self
            .fenced_root(writer, id, stream, &observed, &progress.scans)
            .await
        {
            Ok(root) => Run::Done(Resolution::Version(root.version())),
            Err(run) => run,
        }
    }

    /// One coherent point read of the stream's epoch and head, after the scope check.
    async fn observe(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        progress: &ProgressOf<Backend, A, Codec, Authority>,
    ) -> Result<PolicyRead<Backend::AllPosition>, ResolutionOf<Backend, A, Codec, Authority>> {
        self.check_scope(id, progress.host())
            .map_err(Resolution::Authority)?;
        ledger::read_policy(self.family.store.raw(), stream, None)
            .await
            .map_err(Resolution::Read)
    }

    /// The writer's verified root, admitted and caught up to `observed`.
    async fn fenced_root<'writer>(
        &self,
        writer: &'writer mut Writer<A, Codec>,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        observed: &PolicyRead<Backend::AllPosition>,
        scans: &Scans,
    ) -> Result<&'writer AggregateRoot<A>, RunOf<Backend, A, Codec, Authority>> {
        let fresh = Fresh {
            epoch: observed.epoch.map(HostingEpoch::new),
            head: observed.head,
            revision: writer.revision,
            horizon: None,
        };
        self.load(writer, id, stream, &fresh, scans).await?;
        let Cache::Ready(root) = &writer.cache else {
            unreachable!("a loaded writer holds the verified root");
        };
        Ok(root)
    }

    fn versioned_state(root: &AggregateRoot<A>) -> RunOf<Backend, A, Codec, Authority> {
        Run::Done(match root.state() {
            Ok(state) => Resolution::Current(VersionedState {
                state: state.clone(),
                version: root.version(),
            }),
            Err(cause) => Resolution::Prepare(PrepareError::Kernel(cause)),
        })
    }

    pub(in crate::durable) async fn load(
        &self,
        writer: &mut Writer<A, Codec>,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        fresh: &Fresh,
        scans: &Scans,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        Self::check_writer(writer, fresh.epoch, fresh.head)?;
        self.admit(&mut writer.claim).await?;
        writer.discard_behind_floor();
        match &writer.cache {
            Cache::Ready(_) => return Ok(()),
            Cache::Quarantined(record) => {
                return Err(Run::Done(Resolution::Quarantined(Arc::clone(record))));
            }
            Cache::Reload => {}
        }
        let root = match replay::replay_with_snapshot(
            &self.family.store,
            &self.family.codec,
            id.get().clone(),
            stream,
            fresh.head,
            &self.snapshots,
            scans,
        )
        .await
        {
            Ok(root) => root,
            Err(ReplayError::Read { stream, cause }) => {
                return Err(Run::Done(Resolution::ReplayRead { stream, cause }));
            }
            Err(ReplayError::Quarantined(record)) => {
                let record = Arc::new(record);
                writer.cache = Cache::Quarantined(Arc::clone(&record));
                return Err(Run::Done(Resolution::Quarantined(record)));
            }
        };
        let actual = root.version();
        // Keep the freshly replayed state in the session until its result is published.
        writer.cache = Cache::Ready(root);
        if actual < writer.floor {
            return Err(Run::Done(Resolution::Regressed {
                floor: writer.floor,
                actual,
            }));
        }
        writer.floor = actual;
        Ok(())
    }
}
