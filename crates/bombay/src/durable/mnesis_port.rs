//! The Mnesis interpreter for the native durable Entity effect.

use core::cmp::Ordering;
use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis::{Aggregate, Version};
use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandKey, PolicyRevision};

use crate::domain::durable::Horizon;
use crate::entity::EntityId;
use crate::entity::durable::{DurablePort, Progress, SessionUpdate, sealed};
use crate::ports::identity::ProtocolName;
use crate::ports::job::JobQueueName;

use super::family_port::ErasedCommand;
use super::job::recipient::{self, OwnJobStop};
use super::ledger::{self, Point, Window};
use super::migration::NoMigration;
pub use super::mnesis_types::{AuthorityError, Evidence, RecordError, Resolution};
pub(super) use super::mnesis_types::{Cache, Claim, Writer};
pub(crate) use super::namespace::{Assigned, FamilyPort, StreamAddressing, StreamScope, Streams};
pub use super::namespace::{AssignedKeys, Namespace, ScopeError};
use super::placement::{Assignments, Holder, PlacementScope};
use super::replay::{NoSnapshots, SnapshotPolicy};
use super::sharding::{ShardLayout, ShardPlacement, ShardRefusal, TurnSeat};
use super::{
    AdvanceError, CommandGeneration, CommandOffer, DurabilityMode, DurableRequest,
    DurableStoreBackend, EventCodec, Hosted, HostingEpoch, InboxViolation, IssueError,
    OrdinaryCommandId, Receipts, TransferError,
};

mod activate;
mod attempt;
mod read;

pub(super) const FIRST_GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);

pub(crate) type IdOf<A> = <A as Aggregate>::Id;

/// Resolve effective `(namespace, dedicated_family)` overrides for an aggregate family.
pub(crate) fn resolve_aggregate_partition(
    streams: &Streams<impl Sized>,
    family_override: Option<ProtocolName>,
    namespace_override: Option<Namespace>,
) -> (Option<Namespace>, Option<ProtocolName>) {
    match (namespace_override, streams) {
        (Some(custom), _) => (
            Some(match family_override {
                Some(name) => custom.with_family(name),
                None => custom,
            }),
            None,
        ),
        (None, Streams::Shared { namespace, .. }) => (
            Some(match family_override {
                Some(name) => namespace.with_family(name),
                None => namespace.clone(),
            }),
            None,
        ),
        (None, Streams::Dedicated) => (None, family_override),
    }
}

/// Resolve the exclusive [`StreamScope`] claimed by an aggregate partition, if any.
pub(crate) fn compute_stream_scope<Authority>(
    streams: &Streams<Authority>,
    namespace: Option<&Namespace>,
    dedicated_family: Option<&ProtocolName>,
) -> Option<StreamScope> {
    if matches!(
        streams,
        Streams::Shared {
            mode: DurabilityMode::Assigned(Assigned {
                keys: AssignedKeys::Existing,
                ..
            }),
            ..
        }
    ) {
        return None;
    }
    if let Some(namespace) = namespace {
        return Some(StreamScope::Namespaced(namespace.clone()));
    }
    if let Some(name) = dedicated_family {
        return Some(StreamScope::DedicatedFamily(name.clone()));
    }
    Some(StreamScope::Dedicated)
}

/// Driver-free durable port of one hosted aggregate. All admission and writes
/// share one Mnesis inbox.
///
/// The port needs exclusive guarded-write access to its stream namespace. Raw
/// appends and unguarded command writes bypass the retention and fencing checks.
pub(crate) struct Mnesis<
    Backend,
    A: Hosted,
    Codec,
    Authority = Infallible,
    Snap = NoSnapshots,
    Mig = NoMigration,
> {
    pub(crate) family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
    pub(super) namespace: Option<Namespace>,
    dedicated_family: Option<ProtocolName>,
    receipts: Receipts,
    snapshots: Snap,
    placement: ShardPlacement,
    aggregate: PhantomData<fn() -> A>,
}

impl<Backend, A: Hosted, Codec, Authority, Snap: Clone, Mig> Clone
    for Mnesis<Backend, A, Codec, Authority, Snap, Mig>
{
    fn clone(&self) -> Self {
        Self {
            family: Arc::clone(&self.family),
            namespace: self.namespace.clone(),
            dedicated_family: self.dedicated_family.clone(),
            receipts: self.receipts,
            snapshots: self.snapshots.clone(),
            placement: self.placement.clone(),
            aggregate: PhantomData,
        }
    }
}

impl<Backend, A: Hosted, Codec, Authority, Mig>
    Mnesis<Backend, A, Codec, Authority, NoSnapshots, Mig>
{
    /// Host one aggregate on a configured store; replies are recorded.
    #[allow(dead_code, reason = "used directly by durable whitebox harnesses")]
    pub(crate) fn hosted(family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>) -> Self {
        Self::hosted_with(family, None, None)
    }

    /// Host one aggregate on a configured store with optional per-aggregate
    /// family or namespace isolation.
    pub(crate) fn hosted_with(
        family: Arc<FamilyPort<Backend, Codec, Authority, Mig>>,
        family_override: Option<ProtocolName>,
        namespace_override: Option<Namespace>,
    ) -> Self {
        let (namespace, dedicated_family) =
            resolve_aggregate_partition(&family.streams, family_override, namespace_override);
        Self {
            family,
            namespace,
            dedicated_family,
            receipts: Receipts::Record,
            snapshots: NoSnapshots,
            placement: ShardPlacement::Local(ShardLayout::UnshardedSingleton),
            aggregate: PhantomData,
        }
    }
}

impl<Backend, A: Hosted, Codec, Authority, Snap, Mig>
    Mnesis<Backend, A, Codec, Authority, Snap, Mig>
{
    pub(crate) fn with_snapshots<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> Mnesis<Backend, A, Codec, Authority, NextSnap, Mig> {
        Mnesis {
            family: self.family,
            namespace: self.namespace,
            dedicated_family: self.dedicated_family,
            receipts: self.receipts,
            snapshots,
            placement: self.placement,
            aggregate: PhantomData,
        }
    }

    /// Serve only the Entities whose shard this node holds.
    pub(crate) fn placed_by(mut self, placement: ShardPlacement) -> Self {
        self.placement = placement;
        self
    }

    pub(crate) const fn placement(&self) -> &ShardPlacement {
        &self.placement
    }

    /// Admit one turn of `session`'s Entity on this node.
    ///
    /// A writer from an earlier tenure of the shard is dropped, because another node may
    /// have written since. The next command claims the stream again, and that claim fences
    /// every older writer of it.
    async fn admit_turn(&self, session: &mut Session<A>) -> Result<TurnSeat, ShardRefusal> {
        let shard = self.placement.shard_of(session.id.get().as_ref());
        let seat = self.placement.admit(shard).await?;
        if session.tenure != seat.fence() {
            session.writer = None;
            session.tenure = seat.fence();
        }
        Ok(seat)
    }

    /// Check that no other node had claimed the shard of `seat`.
    async fn confirm_seat(&self, seat: &TurnSeat) -> Result<(), RunOf<A>> {
        seat.confirm().await.map_err(|refusal| {
            if let Some(clerk) = self.placement.clerk() {
                clerk.nudge();
            }
            Run::Done(Resolution::Authority(AuthorityError::Shard(refusal)))
        })
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.family.fault_monitor.is_poisoned()
    }

    /// Report a storage fault this family observed under the store's own policy.
    pub(crate) fn report_store_fault(&self) {
        let monitor = &self.family.fault_monitor;
        let _reaction = monitor.report(monitor.default_policy());
    }

    pub(crate) fn addressing(&self) -> StreamAddressing {
        if matches!(
            &self.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(Assigned {
                    keys: AssignedKeys::Existing,
                    ..
                }),
                ..
            }
        ) {
            return StreamAddressing::AssignedExisting;
        }
        if let Some(namespace) = &self.namespace {
            return StreamAddressing::Namespaced(namespace.clone());
        }
        if let Some(name) = &self.dedicated_family {
            return StreamAddressing::DedicatedFamily(name.clone());
        }
        StreamAddressing::Dedicated
    }

    pub(super) fn stream_key(&self, id: &EntityId<IdOf<A>>) -> StreamKey {
        self.addressing()
            .stream_key_for_entity_id(id.get().as_ref())
    }

    /// Whether the Entity's key would name a stream another partition of the store frames.
    pub(super) fn reserves(&self, id: &EntityId<IdOf<A>>) -> bool {
        self.addressing().reserves(id.get().as_ref())
    }

    /// Select recording before sharing the port with the Entity host.
    #[cfg(test)]
    pub(crate) const fn with_receipts(mut self, receipts: Receipts) -> Self {
        self.receipts = receipts;
        self
    }
}

impl<Backend: DurableStoreBackend, A: Hosted, Codec: EventCodec<A>, Authority, Snap, Mig>
    Mnesis<Backend, A, Codec, Authority, Snap, Mig>
{
    /// Install a window on a pristine stream or advance the existing window monotonically.
    ///
    /// # Errors
    /// Returns the authoritative refusal, a read error, or an uncertain compare-and-set.
    pub async fn advance(
        &self,
        id: &EntityId<IdOf<A>>,
        issued: CommandGeneration,
        expired: Option<CommandGeneration>,
    ) -> Result<PolicyRevision, AdvanceError> {
        if self.reserves(id) {
            return Err(AdvanceError::ReservedId);
        }
        let stream = self.stream_key(id);
        let next =
            Horizon::new(stream.as_bytes(), issued, expired).map_err(AdvanceError::Invalid)?;
        let result = ledger::advance(self.family.store.raw(), &stream, &next).await;
        if result
            .as_ref()
            .is_err_and(AdvanceError::is_fatal_store_fault)
        {
            self.report_store_fault();
        }
        result
    }

    /// Open `first` on a pristine stream without bumping an already-opened policy.
    pub(crate) async fn open_initial(
        &self,
        id: &EntityId<IdOf<A>>,
        first: CommandGeneration,
    ) -> Result<(), AdvanceError> {
        if self.reserves(id) {
            return Err(AdvanceError::ReservedId);
        }
        let stream = self.stream_key(id);
        let result = ledger::open_initial(self.family.store.raw(), &stream, first).await;
        if result
            .as_ref()
            .is_err_and(AdvanceError::is_fatal_store_fault)
        {
            self.report_store_fault();
        }
        result
    }

    /// Issue a random ordinary identity from the current durable issuance generation.
    ///
    /// # Errors
    /// The current window must be readable and open. System randomness errors are retained.
    pub async fn issue(&self, id: &EntityId<IdOf<A>>) -> Result<OrdinaryCommandId, IssueError> {
        if self.reserves(id) {
            return Err(IssueError::ReservedId);
        }
        let stream = self.stream_key(id);
        let read = match ledger::read_policy(self.family.store.raw(), &stream, None).await {
            Ok(read) => read,
            Err(failure) => {
                let refused = IssueError::from(failure);
                if matches!(refused, IssueError::Read(_)) {
                    self.report_store_fault();
                }
                return Err(refused);
            }
        };
        if read.command.is_some() {
            self.report_store_fault();
            return Err(IssueError::UnexpectedLookup);
        }
        let Window { current, .. } = match Window::read(stream.as_bytes(), read.policy) {
            Ok(window) => window,
            Err(cause) => {
                if !matches!(cause, super::PolicyError::Missing) {
                    self.report_store_fault();
                }
                return Err(IssueError::Policy(cause));
            }
        };
        let generation = current.issued_through();
        if current.expired_through() == Some(generation) {
            return Err(IssueError::Closed {
                through: generation,
            });
        }
        ledger::issue(generation)
    }
}

/// State owned by one native activation.
pub(crate) struct Session<A: Hosted> {
    pub(super) id: EntityId<IdOf<A>>,
    pub(super) stream: StreamKey,
    pub(super) writer: Option<Writer<A>>,
    /// The shard tenure `writer` was claimed in.
    pub(super) tenure: Option<NonZeroU64>,
}

pub(super) struct Offer<'offer> {
    pub(super) command: &'offer CommandOffer,
    pub(super) key: CommandKey,
    pub(super) seat: &'offer TurnSeat,
}

pub(super) struct Fresh {
    pub(super) epoch: Option<HostingEpoch>,
    pub(super) head: Option<Version>,
    pub(super) revision: PolicyRevision,
}

pub(super) struct WriterTarget<'scope> {
    pub(super) scope: &'scope PlacementScope,
    pub(super) holder: &'scope Holder,
}

pub(super) struct SelectedScope {
    pub(super) placement: PlacementScope,
}

pub(super) enum Run<Result> {
    Done(Result),
    Drain(Result),
    Settled,
    SettledDrain,
}

pub(super) type RunOf<A> = Run<Resolution<A>>;
pub(super) type ProgressOf<A> = Progress<Resolution<A>>;

impl<Backend, A: Hosted, Codec, Authority, Snap, Mig> sealed::Sealed
    for Mnesis<Backend, A, Codec, Authority, Snap, Mig>
{
}

impl<Backend, A, Codec, Authority, Snap, Mig> DurablePort
    for Mnesis<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: DurableStoreBackend,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: 'static,
{
    type Id = IdOf<A>;
    type Request = DurableRequest<A>;
    type Outcome = Resolution<A>;
    type Session = Session<A>;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session {
        let stream = self.stream_key(&id);
        Session {
            id,
            stream,
            writer: None,
            tenure: None,
        }
    }

    async fn execute(
        &self,
        mut session: Self::Session,
        request: DurableRequest<A>,
        progress: &mut Progress<Self::Outcome>,
    ) -> SessionUpdate<Self::Session> {
        if self.is_poisoned() {
            progress.settle(Resolution::StorePoisoned);
            return SessionUpdate::Drain;
        }
        if self.reserves(&session.id) {
            progress.settle(Resolution::Authority(AuthorityError::Scope(
                ScopeError::Reserved,
            )));
            return SessionUpdate::Resume(session);
        }
        let seat = match self.admit_turn(&mut session).await {
            Ok(seat) => seat,
            Err(refusal) => {
                progress.settle(Resolution::Authority(AuthorityError::Shard(refusal)));
                return SessionUpdate::Resume(session);
            }
        };
        let run = match request {
            DurableRequest::Read => self.current(&mut session, &seat, progress).await,
            DurableRequest::Version => self.version(&mut session, &seat, progress).await,
            DurableRequest::HostingEpoch => Run::Done(Resolution::HostingEpoch(
                session.writer.as_ref().map(|writer| writer.claim.epoch()),
            )),
            DurableRequest::Activate => self.activate(&mut session, &seat, progress).await,
            DurableRequest::Recover(offer) => {
                let offer = Offer {
                    key: ledger::key(&session.stream, &offer),
                    command: &offer,
                    seat: &seat,
                };
                self.run(&mut session, &offer, Turn::Recover, progress)
                    .await
            }
            DurableRequest::Execute { offer, command } => {
                let offer = Offer {
                    key: ledger::key(&session.stream, &offer),
                    command: &offer,
                    seat: &seat,
                };
                self.run(&mut session, &offer, Turn::Execute(command), progress)
                    .await
            }
            DurableRequest::ExecuteOwnJob {
                queue,
                offer,
                command,
            } => {
                let offer = Offer {
                    key: ledger::key(&session.stream, &offer),
                    command: &offer,
                    seat: &seat,
                };
                let turn = Turn::ExecuteOwnJob { queue, command };
                self.run(&mut session, &offer, turn, progress).await
            }
        };
        match run {
            Run::Done(result) => {
                if result.is_fatal_store_fault() {
                    self.report_store_fault();
                }
                progress.settle(result);
                if let Some(writer) = session.writer.as_mut() {
                    writer.discard_behind_floor();
                }
                SessionUpdate::Resume(session)
            }
            Run::Drain(result) => {
                if result.is_fatal_store_fault() {
                    self.report_store_fault();
                }
                progress.settle(result);
                SessionUpdate::Drain
            }
            Run::Settled => SessionUpdate::Resume(session),
            Run::SettledDrain => SessionUpdate::Drain,
        }
    }
}

/// What one turn on an offer does once the store holds no record of it.
enum Turn<A: Aggregate> {
    /// Answer that no record exists.
    Recover,
    Execute(ErasedCommand<A>),
    /// Execute only while `queue` still runs the offered job of this Entity.
    ExecuteOwnJob {
        queue: JobQueueName,
        command: ErasedCommand<A>,
    },
}

#[derive(Clone, Copy)]
pub(super) struct Execution<'command, 'session> {
    pub(super) offer: &'command Offer<'command>,
    pub(super) stream: &'session StreamKey,
    pub(super) revision: PolicyRevision,
}

#[derive(Clone, Copy)]
pub(super) enum RunPointMode {
    ExecuteUnloaded,
    InspectUnloaded,
    Loaded,
}

impl<Backend, A, Codec, Authority, Snap, Mig> Mnesis<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: DurableStoreBackend,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
    Mig: 'static,
{
    async fn run(
        &self,
        session: &mut Session<A>,
        offer: &Offer<'_>,
        turn: Turn<A>,
        progress: &mut ProgressOf<A>,
    ) -> RunOf<A> {
        let Session {
            id, stream, writer, ..
        } = session;
        let selected = match self.check_scope(id, progress.host()) {
            Ok(scope) => scope,
            Err(cause) => return Run::Done(Resolution::Authority(cause)),
        };
        let point_mode = match (&turn, writer.is_some()) {
            (_, true) => RunPointMode::Loaded,
            (Turn::Recover, false) => RunPointMode::InspectUnloaded,
            (Turn::Execute(_) | Turn::ExecuteOwnJob { .. }, false) => RunPointMode::ExecuteUnloaded,
        };
        let point = match self.read_run_point(stream, offer, point_mode).await {
            Ok(point) => point,
            Err(result) => return Run::Done(result),
        };
        if let Err(run) = Self::check_point(writer.as_mut(), &point, &turn) {
            return run;
        }
        let mut fresh = match Self::classify(stream, offer, point) {
            Ok(fresh) => fresh,
            Err(result) => return Run::Done(result),
        };
        let (own_queue, command) = match turn {
            Turn::Recover => return Run::Done(Resolution::Missing),
            Turn::Execute(command) => (None, command),
            Turn::ExecuteOwnJob { queue, command } => (Some(queue), command),
        };
        let writer = match writer {
            Some(writer) => writer,
            unloaded @ None => {
                let target =
                    selected
                        .as_ref()
                        .zip(progress.host())
                        .map(|(scope, host)| WriterTarget {
                            scope,
                            holder: &host.holder,
                        });
                if let Err(run) = self.confirm_seat(offer.seat).await {
                    return run;
                }
                let claim = match self.claim(id, stream, fresh.epoch, target).await {
                    Ok(claim) => claim,
                    Err(cause) => return Self::unclaimed(cause),
                };
                let writer = unloaded.insert(Writer::new(claim, fresh.head, fresh.revision));
                fresh = match self.refresh(stream, offer, writer).await {
                    Ok(fresh) => fresh,
                    Err(run) => return run,
                };
                writer
            }
        };
        if let Err(run) = self.load(writer, id, stream, &fresh, &progress.scans).await {
            return run;
        }
        if let Err(run) = self.keep_seat(offer, own_queue.as_ref()).await {
            return run;
        }
        let execution = Execution {
            offer,
            stream,
            revision: fresh.revision,
        };
        self.attempt(writer, execution, command, progress).await
    }

    /// Whether the loaded writer may still decide `offer`.
    async fn keep_seat(
        &self,
        offer: &Offer<'_>,
        own_queue: Option<&JobQueueName>,
    ) -> Result<(), RunOf<A>> {
        // A node that claimed the shard since fences this writer only once it uses the stream.
        self.confirm_seat(offer.seat).await?;
        match own_queue {
            Some(queue) => self
                .check_own_job(queue, offer.command)
                .await
                .map_err(Run::Done),
            None => Ok(()),
        }
    }

    /// Whether `queue` still runs the job in `offer`, which this Entity set for itself.
    ///
    /// It runs under the loaded writer, so no event of this stream can appear between the
    /// check and the guarded commit that follows it.
    async fn check_own_job(
        &self,
        queue: &JobQueueName,
        offer: &CommandOffer,
    ) -> Result<(), Resolution<A>> {
        let Some(run) = offer.job_run() else {
            return Ok(());
        };
        recipient::check_own_job(&self.family.store, &self.family.streams, queue, run)
            .await
            .map_err(|stop| match stop {
                OwnJobStop::Refused(refusal) => Resolution::JobRefused(refusal),
                OwnJobStop::NotApplied(cause) => Resolution::NotApplied(cause),
                OwnJobStop::Store(cause) => Resolution::Read(cause),
            })
    }

    /// The writer claim failed. The activation retires unless the store proves that it did
    /// nothing and no reservation is outstanding.
    pub(super) fn unclaimed(cause: AuthorityError) -> RunOf<A> {
        match cause {
            AuthorityError::Transfer {
                reservation: None,
                cause: TransferError::NotApplied(cause),
                ..
            } => Run::Done(Resolution::NotApplied(cause)),
            refused => Run::Drain(Resolution::Authority(refused)),
        }
    }

    fn check_writer_parts(
        offered: HostingEpoch,
        floor: &mut Option<Version>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<A>> {
        Self::check_epoch(offered, current)?;
        if head < *floor {
            return Err(Run::Done(Resolution::Regressed {
                floor: *floor,
                actual: head,
            }));
        }
        *floor = head;
        Ok(())
    }

    pub(super) fn check_writer(
        writer: &mut Writer<A>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<A>> {
        Self::check_writer_parts(writer.claim.epoch(), &mut writer.floor, current, head)
    }

    fn check_point(
        writer: Option<&mut Writer<A>>,
        point: &Point<Backend::AllPosition>,
        turn: &Turn<A>,
    ) -> Result<(), RunOf<A>> {
        if let Some(writer) = writer {
            if !matches!(turn, Turn::Recover) {
                Self::check_writer(writer, point.epoch, point.head)?;
            }
            Self::check_revision(writer, point).map_err(Run::Done)?;
        }
        Ok(())
    }

    fn check_epoch(offered: HostingEpoch, current: Option<HostingEpoch>) -> Result<(), RunOf<A>> {
        match current.cmp(&Some(offered)) {
            Ordering::Greater => Err(Run::Drain(Resolution::Authority(AuthorityError::Stale {
                offered,
                current,
            }))),
            Ordering::Less => Err(Run::Done(Resolution::Authority(
                AuthorityError::EpochRegressed { offered, current },
            ))),
            Ordering::Equal => Ok(()),
        }
    }

    pub(super) fn check_revision_policy(
        writer_revision: &mut PolicyRevision,
        current: Option<PolicyRevision>,
    ) -> Result<(), Resolution<A>> {
        if let Some(current) = current {
            if current.get() < writer_revision.get() {
                return Err(Resolution::Inbox(InboxViolation::PolicyRegressed {
                    floor: *writer_revision,
                    current,
                }));
            }
            *writer_revision = current;
        }
        Ok(())
    }

    fn check_revision_parts(
        writer_revision: &mut PolicyRevision,
        point: &Point<Backend::AllPosition>,
    ) -> Result<(), Resolution<A>> {
        Self::check_revision_policy(
            writer_revision,
            point.policy.as_ref().map(|policy| policy.revision),
        )
    }

    fn check_revision(
        writer: &mut Writer<A>,
        point: &Point<Backend::AllPosition>,
    ) -> Result<(), Resolution<A>> {
        Self::check_revision_parts(&mut writer.revision, point)
    }

    async fn refresh(
        &self,
        stream: &StreamKey,
        offer: &Offer<'_>,
        writer: &mut Writer<A>,
    ) -> Result<Fresh, RunOf<A>> {
        let point = self.point(stream, offer.key).await.map_err(Run::Done)?;
        Self::check_writer(writer, point.epoch, point.head)?;
        Self::check_revision(writer, &point).map_err(Run::Done)?;
        Self::classify(stream, offer, point).map_err(Run::Done)
    }
}
