//! Acquiring or verifying the active writer of one hosted aggregate without running a command.

use mnesis_store::StreamKey;

use crate::entity::EntityId;

use super::super::ledger::{self, Window};
use super::super::placement::{Assignments, PlacementScope};
use super::super::replay::SnapshotPolicy;
use super::super::sharding::TurnSeat;
use super::super::{DurableStoreBackend, EventCodec, Hosted, HostingEpoch};
use super::{
    FIRST_GENERATION, Fresh, IdOf, Mnesis, ProgressOf, Resolution, Run, RunOf, Session, Writer,
    WriterTarget,
};

impl<Backend, A, Codec, Authority, Snap, Mig> Mnesis<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: DurableStoreBackend,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: 'static,
{
    /// Acquire or verify this activation's writer claim and hydrated root.
    ///
    /// An active writer keeps its epoch and, when its root is loaded, replays nothing.
    pub(super) async fn activate(
        &self,
        session: &mut Session<A>,
        seat: &TurnSeat,
        progress: &ProgressOf<A>,
    ) -> RunOf<A> {
        match self.claimed_writer(session, seat, progress).await {
            Ok(writer) => Run::Done(Resolution::Activated(writer.claim.epoch())),
            Err(run) => run,
        }
    }

    /// The writer of this activation with its root loaded, claimed first if there is none.
    pub(super) async fn claimed_writer<'session>(
        &self,
        session: &'session mut Session<A>,
        seat: &TurnSeat,
        progress: &ProgressOf<A>,
    ) -> Result<&'session mut Writer<A>, RunOf<A>> {
        let Session {
            id, stream, writer, ..
        } = session;
        let selected = self
            .check_scope(id, progress.host())
            .map_err(|cause| Run::Done(Resolution::Authority(cause)))?;
        let writer = match writer {
            Some(active) => active,
            unloaded @ None => {
                self.confirm_seat(seat).await?;
                let claimed = self
                    .cold_writer(id, stream, selected.as_ref(), progress)
                    .await?;
                unloaded.insert(claimed)
            }
        };
        self.hydrate_writer(id, stream, writer, progress).await?;
        Ok(writer)
    }

    async fn cold_writer(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        selected: Option<&PlacementScope>,
        progress: &ProgressOf<A>,
    ) -> Result<Writer<A>, RunOf<A>> {
        let store = self.family.store.raw();
        let mut read = ledger::read_policy(store, stream, None)
            .await
            .map_err(|failure| Run::Done(failure.into()))?;
        if read.policy.is_none() && read.epoch.is_none() && read.head.is_none() {
            ledger::open_initial(store, stream, FIRST_GENERATION)
                .await
                .map_err(|cause| Run::Done(cause.into()))?;
            read = ledger::read_policy(store, stream, None)
                .await
                .map_err(|failure| Run::Done(failure.into()))?;
        }
        let window = Window::read(stream.as_bytes(), read.policy).map_err(|cause| {
            Run::Done(Resolution::Policy {
                cause,
                observed: None,
            })
        })?;
        let target = selected
            .zip(progress.host())
            .map(|(scope, host)| WriterTarget {
                scope,
                holder: &host.holder,
            });
        let claim = self
            .claim(id, stream, read.epoch.map(HostingEpoch::new), target)
            .await
            .map_err(Self::unclaimed)?;
        Ok(Writer::new(claim, read.head, window.revision))
    }

    async fn hydrate_writer(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        writer: &mut Writer<A>,
        progress: &ProgressOf<A>,
    ) -> Result<(), RunOf<A>> {
        let read = ledger::read_policy(self.family.store.raw(), stream, None)
            .await
            .map_err(|failure| Run::Done(failure.into()))?;
        let epoch = read.epoch.map(HostingEpoch::new);
        Self::check_writer(writer, epoch, read.head)?;
        let window = Window::read(stream.as_bytes(), read.policy).map_err(|cause| {
            Run::Done(Resolution::Policy {
                cause,
                observed: None,
            })
        })?;
        Self::check_revision_policy(&mut writer.revision, Some(window.revision))
            .map_err(Run::Done)?;
        let fresh = Fresh {
            epoch,
            head: read.head,
            revision: window.revision,
        };
        self.load(writer, id, stream, &fresh, &progress.scans).await
    }
}
