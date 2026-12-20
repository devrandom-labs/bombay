//! The Mnesis interpreter for the native durable Entity effect.

use core::cmp::Ordering;
use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis::{Aggregate, AggregateRoot, Version};
use mnesis_store::inbox::{CommandKey, CommandLookup, PolicyInbox, PolicyRevision};
use mnesis_store::{RawEventStore, StreamKey};
use parking_lot::Mutex;

use crate::domain::durable::Horizon;
use crate::entity::durable::{DurablePort, Progress, SessionUpdate, sealed};
use crate::entity::{EntityId, Scans};
use crate::ports::identity::ProtocolName;
use crate::ports::outbox::OwnedStreamScope;

use super::command::record::{self, RecordedLookup};
use super::command::{self, OutboxPrepareContext, PrepareInput};
use super::ledger::{self, Fence, Point, Submission, Window};
pub use super::mnesis_types::{AuthorityError, Evidence, RecordError, Resolution};
pub(super) use super::mnesis_types::{Cache, Claim, Writer};
pub(crate) use super::namespace::{Assigned, FamilyPort, StreamScope, Streams};
pub use super::namespace::{AssignedKeys, Namespace, ScopeError};
use super::outbox::{MnesisOutbox, OutboxStreamAddressing};
use super::placement::{Assignments, Holder, PlacementScope};
use super::reminder::{self, MnesisReminders, ScopeCacheState};
use super::replay::{self, NoSnapshots, ReplayError, SnapshotPolicy};
use super::{
    AdvanceError, CommandGeneration, CommandOffer, Decide, DeduplicationStop, DurabilityMode,
    DurableRequest, EventCodec, Hosted, HostingEpoch, InboxViolation, IssueError,
    OrdinaryCommandId, Receipts,
};

pub(super) const FIRST_GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);
const MAX_STALE_POLICY_RETRIES: usize = 4;

pub(crate) type IdOf<A> = <A as Aggregate>::Id;
type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;
type StoreErrorOf<Backend> = <Backend as RawEventStore>::Error;
type AuthorityErrorOf<A, Authority> = <Authority as Assignments<IdOf<A>>>::Error;
pub(crate) type ResolutionOf<Backend, A, Codec, Authority> =
    Resolution<Backend, A, Codec, AuthorityErrorOf<A, Authority>>;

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
pub(crate) struct Mnesis<Backend, A: Hosted, Codec, Authority = Infallible, Snap = NoSnapshots> {
    pub(crate) family: Arc<FamilyPort<Backend, Codec, Authority>>,
    pub(super) namespace: Option<Namespace>,
    dedicated_family: Option<ProtocolName>,
    receipts: Receipts,
    reminder_cache: Arc<Mutex<ScopeCacheState>>,
    snapshots: Snap,
    aggregate: PhantomData<fn() -> A>,
}

impl<Backend, A: Hosted, Codec, Authority, Snap: Clone> Clone
    for Mnesis<Backend, A, Codec, Authority, Snap>
{
    fn clone(&self) -> Self {
        Self {
            family: Arc::clone(&self.family),
            namespace: self.namespace.clone(),
            dedicated_family: self.dedicated_family.clone(),
            receipts: self.receipts,
            reminder_cache: Arc::clone(&self.reminder_cache),
            snapshots: self.snapshots.clone(),
            aggregate: PhantomData,
        }
    }
}

impl<Backend, A: Hosted, Codec, Authority> Mnesis<Backend, A, Codec, Authority, NoSnapshots> {
    /// Host one aggregate on a configured store; replies are recorded.
    #[allow(dead_code, reason = "used directly by durable whitebox harnesses")]
    pub(crate) fn hosted(family: Arc<FamilyPort<Backend, Codec, Authority>>) -> Self {
        Self::hosted_with(family, None, None)
    }

    /// Host one aggregate on a configured store with optional per-aggregate
    /// family or namespace isolation.
    pub(crate) fn hosted_with(
        family: Arc<FamilyPort<Backend, Codec, Authority>>,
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
            reminder_cache: reminder::new_shared_cache(),
            snapshots: NoSnapshots,
            aggregate: PhantomData,
        }
    }
}

impl<Backend, A: Hosted, Codec, Authority, Snap> Mnesis<Backend, A, Codec, Authority, Snap> {
    pub(crate) fn with_snapshots<NextSnap>(
        self,
        snapshots: NextSnap,
    ) -> Mnesis<Backend, A, Codec, Authority, NextSnap> {
        Mnesis {
            family: self.family,
            namespace: self.namespace,
            dedicated_family: self.dedicated_family,
            receipts: self.receipts,
            reminder_cache: self.reminder_cache,
            snapshots,
            aggregate: PhantomData,
        }
    }

    pub(crate) fn is_poisoned(&self) -> bool {
        self.family.fault_monitor.is_poisoned()
    }

    pub(crate) fn escalate_fatal_fault(&self) {
        self.family.fault_monitor.escalate_fatal_fault();
    }

    pub(crate) fn outbox_addressing(&self) -> OutboxStreamAddressing {
        if let Streams::Shared {
            namespace: shared_namespace,
            mode:
                DurabilityMode::Assigned(Assigned {
                    keys: AssignedKeys::Existing,
                    ..
                }),
        } = &self.family.streams
        {
            let effective = self.namespace.as_ref().unwrap_or(shared_namespace);
            return OutboxStreamAddressing::AssignedExisting {
                deployment: effective.deployment().clone(),
                family: effective.family().clone(),
            };
        }
        if let Some(namespace) = &self.namespace {
            return OutboxStreamAddressing::Namespaced(namespace.clone());
        }
        if let Some(name) = &self.dedicated_family {
            return OutboxStreamAddressing::DedicatedFamily(name.clone());
        }
        OutboxStreamAddressing::Dedicated
    }

    pub(crate) fn outbox(&self) -> MnesisOutbox<Backend>
    where
        Backend: PolicyInbox + 'static,
    {
        MnesisOutbox::new(self.family.store.clone(), self.outbox_addressing())
    }

    pub(crate) fn reminders(&self) -> MnesisReminders<Backend> {
        MnesisReminders::with_shared_cache(
            self.family.store.clone(),
            self.outbox_addressing(),
            Arc::clone(&self.reminder_cache),
        )
    }

    pub(crate) fn outbox_scope(&self, id: &EntityId<IdOf<A>>) -> OwnedStreamScope {
        self.outbox_addressing()
            .scope_for_entity_id(id.get().as_ref())
    }

    pub(super) fn stream_key(&self, id: &EntityId<IdOf<A>>) -> StreamKey {
        self.outbox_addressing()
            .stream_key_for_entity_id(id.get().as_ref())
    }

    /// Select recording before sharing the port with the Entity host.
    #[cfg(test)]
    pub(crate) const fn with_receipts(mut self, receipts: Receipts) -> Self {
        self.receipts = receipts;
        self
    }
}

impl<Backend: PolicyInbox, A: Hosted, Codec: EventCodec<A>, Authority, Snap>
    Mnesis<Backend, A, Codec, Authority, Snap>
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
    ) -> Result<PolicyRevision, AdvanceError<Backend::Error>> {
        let stream = self.stream_key(id);
        let next =
            Horizon::new(stream.as_bytes(), issued, expired).map_err(AdvanceError::Invalid)?;
        let result = ledger::advance(self.family.store.raw(), &stream, &next).await;
        if matches!(
            &result,
            Err(AdvanceError::Read(_) | AdvanceError::Uncertain(_) | AdvanceError::Policy(_))
        ) {
            self.escalate_fatal_fault();
        }
        result
    }

    /// Open `first` on a pristine stream without bumping an already-opened policy.
    pub(crate) async fn open_initial(
        &self,
        id: &EntityId<IdOf<A>>,
        first: CommandGeneration,
    ) -> Result<(), AdvanceError<Backend::Error>> {
        let stream = self.stream_key(id);
        let result = ledger::open_initial(self.family.store.raw(), &stream, first).await;
        if matches!(
            &result,
            Err(AdvanceError::Read(_) | AdvanceError::Uncertain(_) | AdvanceError::Policy(_))
        ) {
            self.escalate_fatal_fault();
        }
        result
    }

    /// Issue a random ordinary identity from the current durable issuance generation.
    ///
    /// # Errors
    /// The current window must be readable and open. System randomness errors are retained.
    pub async fn issue(
        &self,
        id: &EntityId<IdOf<A>>,
    ) -> Result<OrdinaryCommandId, IssueError<Backend::Error>> {
        let stream = self.stream_key(id);
        let read = match ledger::read_policy(self.family.store.raw(), &stream, None).await {
            Ok(read) => read,
            Err(cause) => {
                self.escalate_fatal_fault();
                return Err(IssueError::Read(cause));
            }
        };
        if read.command.is_some() {
            self.escalate_fatal_fault();
            return Err(IssueError::UnexpectedLookup);
        }
        let Window { current, .. } = match Window::read(stream.as_bytes(), read.policy) {
            Ok(window) => window,
            Err(cause) => {
                if !matches!(cause, super::PolicyError::Missing) {
                    self.escalate_fatal_fault();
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
pub(crate) struct Session<A: Hosted, Codec: EventCodec<A>> {
    pub(super) id: EntityId<IdOf<A>>,
    pub(super) stream: StreamKey,
    pub(super) writer: Option<Writer<A, Codec>>,
}

pub(super) struct Offer<'offer> {
    pub(super) command: &'offer CommandOffer,
    pub(super) key: CommandKey,
}

#[derive(Clone, Copy)]
pub(super) struct HorizonBounds {
    pub(super) issued_through: CommandGeneration,
    pub(super) expired_through: Option<CommandGeneration>,
}

pub(super) struct Fresh {
    pub(super) epoch: Option<HostingEpoch>,
    pub(super) head: Option<Version>,
    pub(super) revision: PolicyRevision,
    pub(super) horizon: Option<HorizonBounds>,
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

pub(super) type RunOf<Backend, A, Codec, Authority> =
    Run<ResolutionOf<Backend, A, Codec, Authority>>;
pub(super) type ClaimResult<Backend, A, Authority> =
    Result<Claim, AuthorityError<StoreErrorOf<Backend>, AuthorityErrorOf<A, Authority>>>;
pub(super) type ProgressOf<Backend, A, Codec, Authority> =
    Progress<ResolutionOf<Backend, A, Codec, Authority>>;
pub(super) type FreshResult<Backend, A, Codec, Authority> =
    Result<Fresh, ResolutionOf<Backend, A, Codec, Authority>>;
pub(super) type PointResult<Backend, A, Codec, Authority> =
    Result<Point<PositionOf<Backend>>, ResolutionOf<Backend, A, Codec, Authority>>;

impl<Backend, A: Hosted, Codec, Authority, Snap> sealed::Sealed
    for Mnesis<Backend, A, Codec, Authority, Snap>
{
}

impl<Backend, A, Codec, Authority, Snap> DurablePort for Mnesis<Backend, A, Codec, Authority, Snap>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    type Id = IdOf<A>;
    type Request = DurableRequest<A>;
    type Outcome = ResolutionOf<Backend, A, Codec, Authority>;
    type Session = Session<A, Codec>;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session {
        let stream = self.stream_key(&id);
        Session {
            id,
            stream,
            writer: None,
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
        let run = match request {
            DurableRequest::Read => self.current(&mut session, progress).await,
            DurableRequest::HostingEpoch => Run::Done(Resolution::HostingEpoch(
                session.writer.as_ref().map(|writer| writer.claim.epoch()),
            )),
            DurableRequest::Activate => self.activate(&mut session, progress).await,
            DurableRequest::Recover(offer) => {
                let offer = Offer {
                    key: ledger::key(&session.stream, &offer),
                    command: &offer,
                };
                self.run(&mut session, &offer, None, progress).await
            }
            DurableRequest::Execute { offer, command } => {
                let offer = Offer {
                    key: ledger::key(&session.stream, &offer),
                    command: &offer,
                };
                self.run(&mut session, &offer, Some(command), progress)
                    .await
            }
            DurableRequest::DeliverReminder { dispatch, command } => {
                self.deliver_reminder(&mut session, &dispatch, command, progress)
                    .await
            }
        };
        match run {
            Run::Done(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                if let Some(writer) = session.writer.as_mut() {
                    writer.discard_behind_floor();
                }
                SessionUpdate::Resume(session)
            }
            Run::Drain(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                SessionUpdate::Drain
            }
            Run::Settled => SessionUpdate::Resume(session),
            Run::SettledDrain => SessionUpdate::Drain,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Execution<'command, 'session> {
    pub(super) offer: &'command Offer<'command>,
    pub(super) stream: &'session StreamKey,
    pub(super) revision: PolicyRevision,
}

struct SubmitFence<'a> {
    claim: &'a mut Claim,
    floor: &'a mut Option<Version>,
    writer_revision: &'a mut PolicyRevision,
}

#[derive(Clone, Copy)]
pub(super) enum RunPointMode {
    ExecuteUnloaded,
    InspectUnloaded,
    Loaded,
}

impl<Backend, A, Codec, Authority, Snap> Mnesis<Backend, A, Codec, Authority, Snap>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(super) async fn read_run_point(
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

    async fn run(
        &self,
        session: &mut Session<A, Codec>,
        offer: &Offer<'_>,
        command: Option<Box<dyn Decide<A>>>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Session { id, stream, writer } = session;
        let selected = match self.check_scope(id, progress.host()) {
            Ok(scope) => scope,
            Err(cause) => return Run::Done(Resolution::Authority(cause)),
        };
        let point_mode = match (command.is_some(), writer.is_some()) {
            (_, true) => RunPointMode::Loaded,
            (false, false) => RunPointMode::InspectUnloaded,
            (true, false) => RunPointMode::ExecuteUnloaded,
        };
        let point = match self.read_run_point(stream, offer, point_mode).await {
            Ok(point) => point,
            Err(result) => return Run::Done(result),
        };
        if let Err(run) = Self::check_point(writer.as_mut(), &point, command.as_deref()) {
            return run;
        }
        let mut fresh = match Self::classify(stream, offer, point, progress) {
            Ok(fresh) => fresh,
            Err(result) => return Run::Done(result),
        };
        let Some(command) = command else {
            return Run::Done(Resolution::Missing);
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
                let claim = match self.claim(id, stream, fresh.epoch, target).await {
                    Ok(claim) => claim,
                    Err(cause) => return Run::Drain(Resolution::Authority(cause)),
                };
                let writer = unloaded.insert(Writer::new(claim, fresh.head, fresh.revision));
                fresh = match self.refresh(stream, offer, writer, progress).await {
                    Ok(fresh) => fresh,
                    Err(run) => return run,
                };
                writer
            }
        };
        if let Err(run) = self.load(writer, id, stream, &fresh, &progress.scans).await {
            return run;
        }
        let execution = Execution {
            offer,
            stream,
            revision: fresh.revision,
        };
        self.attempt(id, writer, execution, command, progress).await
    }

    /// Read the current state under the loaded writer's fence, or replay a
    /// private root when this activation has not written yet. Never writes.
    async fn current(
        &self,
        session: &mut Session<A, Codec>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Session { id, stream, writer } = session;
        if let Err(cause) = self.check_scope(id, progress.host()) {
            return Run::Done(Resolution::Authority(cause));
        }
        let read = match ledger::read_policy(self.family.store.raw(), stream, None).await {
            Ok(read) => read,
            Err(cause) => return Run::Done(Resolution::Read(cause)),
        };
        let Some(writer) = writer else {
            return match replay::replay_with_snapshot(
                &self.family.store,
                &self.family.codec,
                id.get().clone(),
                stream,
                read.head,
                &self.snapshots,
                &progress.scans,
            )
            .await
            {
                Ok(root) => Self::state_of(&root),
                Err(ReplayError::Read { stream, cause }) => {
                    Run::Done(Resolution::ReplayRead { stream, cause })
                }
                Err(ReplayError::Quarantined(record)) => {
                    Run::Done(Resolution::Quarantined(Arc::new(record)))
                }
            };
        };
        let fresh = Fresh {
            epoch: read.epoch.map(HostingEpoch::new),
            head: read.head,
            revision: writer.revision,
            horizon: None,
        };
        if let Err(run) = self.load(writer, id, stream, &fresh, &progress.scans).await {
            return run;
        }
        let Cache::Ready(root) = &writer.cache else {
            unreachable!("a loaded writer holds the verified root");
        };
        Self::state_of(root)
    }

    fn state_of(root: &AggregateRoot<A>) -> RunOf<Backend, A, Codec, Authority> {
        Run::Done(match root.state() {
            Ok(state) => Resolution::Current(state.clone()),
            Err(cause) => Resolution::Prepare(command::PrepareError::Kernel(cause)),
        })
    }

    fn check_writer_parts(
        offered: HostingEpoch,
        floor: &mut Option<Version>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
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
        writer: &mut Writer<A, Codec>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        Self::check_writer_parts(writer.claim.epoch(), &mut writer.floor, current, head)
    }

    pub(super) fn check_point<Command: ?Sized>(
        writer: Option<&mut Writer<A, Codec>>,
        point: &Point<Backend::AllPosition>,
        command: Option<&Command>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        if let Some(writer) = writer {
            if command.is_some() {
                Self::check_writer(writer, point.epoch, point.head)?;
            }
            Self::check_revision(writer, point).map_err(Run::Done)?;
        }
        Ok(())
    }

    fn check_epoch(
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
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
    ) -> Result<(), ResolutionOf<Backend, A, Codec, Authority>> {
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
    ) -> Result<(), ResolutionOf<Backend, A, Codec, Authority>> {
        Self::check_revision_policy(
            writer_revision,
            point.policy.as_ref().map(|policy| policy.revision),
        )
    }

    fn check_revision(
        writer: &mut Writer<A, Codec>,
        point: &Point<Backend::AllPosition>,
    ) -> Result<(), ResolutionOf<Backend, A, Codec, Authority>> {
        Self::check_revision_parts(&mut writer.revision, point)
    }

    async fn refresh(
        &self,
        stream: &StreamKey,
        offer: &Offer<'_>,
        writer: &mut Writer<A, Codec>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> Result<Fresh, RunOf<Backend, A, Codec, Authority>> {
        let point = self.point(stream, offer.key).await.map_err(Run::Done)?;
        Self::check_writer(writer, point.epoch, point.head)?;
        Self::check_revision(writer, &point).map_err(Run::Done)?;
        Self::classify(stream, offer, point, progress).map_err(Run::Done)
    }

    pub(super) async fn load(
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

    async fn submit_prepared(
        &self,
        fence_state: &mut SubmitFence<'_>,
        prepared: &command::Prepared<'_, A>,
        execution: &mut Execution<'_, '_>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> Result<Submission<Backend::AllPosition, Backend::Error>, RunOf<Backend, A, Codec, Authority>>
    {
        let epoch = fence_state.claim.epoch();
        let expected = prepared.write().expected;
        let mut stale_policy_retries = 0usize;
        loop {
            let write = prepared.write();
            let fence = Fence {
                key: execution.offer.key,
                revision: execution.revision,
                epoch,
            };
            progress.submitted();
            let submission =
                ledger::submit(self.family.store.raw(), execution.stream, fence, write).await;
            let Submission::StalePolicy(point) = submission else {
                return Ok(submission);
            };
            if !execution.offer.command.is_outbox_delivery()
                || stale_policy_retries >= MAX_STALE_POLICY_RETRIES
            {
                return Ok(Submission::StalePolicy(point));
            }
            Self::check_writer_parts(epoch, fence_state.floor, point.epoch, point.head)?;
            Self::check_revision_parts(fence_state.writer_revision, &point).map_err(Run::Done)?;
            let fresh = Self::classify(execution.stream, execution.offer, point, progress)
                .map_err(Run::Done)?;
            if fresh.head != expected {
                return Ok(Submission::Conflict { actual: fresh.head });
            }
            execution.revision = fresh.revision;
            stale_policy_retries += 1;
            self.admit(fence_state.claim).await?;
        }
    }

    pub(super) async fn attempt(
        &self,
        id: &EntityId<IdOf<A>>,
        writer: &mut Writer<A, Codec>,
        mut execution: Execution<'_, '_>,
        command: Box<dyn Decide<A>>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let epoch = writer.claim.epoch();
        let origin_scope = execution
            .offer
            .command
            .has_event_metadata()
            .then(|| self.outbox_scope(id));
        let Writer {
            claim,
            floor,
            revision: writer_revision,
            cache,
        } = writer;
        let Cache::Ready(root) = cache else {
            unreachable!("attempt requires the verified root");
        };
        let prepared = match command::prepare(PrepareInput {
            root,
            codec: self.family.codec.as_ref(),
            offer: execution.offer.command,
            command,
            receipts: self.receipts,
            outbox: origin_scope.as_ref().map(|scope| OutboxPrepareContext {
                origin_scope: scope,
                epoch,
            }),
        }) {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(cause)) => return Run::Done(Resolution::Rejected(cause)),
            Err(cause) => return Run::Done(Resolution::Prepare(cause)),
        };
        if let Err(run) = self.admit(claim).await {
            return run;
        }
        let expected = prepared.write().expected;
        let mut fence_state = SubmitFence {
            claim,
            floor,
            writer_revision,
        };
        let result = match self
            .submit_prepared(&mut fence_state, &prepared, &mut execution, progress)
            .await
        {
            Ok(submission) => submission,
            Err(run) => {
                let discarded = prepared.discard();
                let settled = self.settle_refusal(run, progress);
                writer.discard_behind_floor();
                drop(discarded);
                return settled;
            }
        };
        if let Submission::Committed(receipt) = result {
            let command::Confirmed { answer, cache } = prepared.confirm(receipt);
            let receipt_check = cache.as_ref().map(drop).map_err(|cause| *cause);
            if receipt_check.is_err() {
                self.escalate_fatal_fault();
            }
            let version = answer.receipt.version;
            match cache {
                Ok(cache) => {
                    writer.floor = version;
                    if cache.apply().is_err() {
                        writer.cache = Cache::Reload;
                    } else {
                        self.maybe_commit_snapshot(
                            execution.stream,
                            expected,
                            version,
                            &writer.cache,
                        )
                        .await;
                    }
                }
                Err(_) => writer.cache = Cache::Reload,
            }
            progress.settle(Resolution::Committed {
                answer,
                receipt_check,
            });
            return Run::Settled;
        }
        let discarded = prepared.discard();
        let replacement = match &result {
            Submission::StaleAuthority { .. } | Submission::StalePolicy(_) => None,
            _ => Some(Cache::Reload),
        };
        let run = Self::refused(writer, execution, expected, result, progress);
        let settled = self.settle_refusal(run, progress);
        if let Some(replacement) = replacement {
            writer.cache = replacement;
        } else {
            writer.discard_behind_floor();
        }
        drop(discarded);
        settled
    }

    async fn maybe_commit_snapshot(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        version: Option<Version>,
        cache: &Cache<A, Codec>,
    ) {
        if let (Some(new_version), Cache::Ready(root)) = (version, cache)
            && self.snapshots.should_persist(expected, new_version)
            && let Ok(state) = root.state()
        {
            self.snapshots
                .commit(
                    &self.family.store,
                    &self.family.codec,
                    stream,
                    new_version,
                    state,
                )
                .await;
        }
    }

    fn settle_refusal(
        &self,
        run: RunOf<Backend, A, Codec, Authority>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        match run {
            Run::Done(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                Run::Settled
            }
            Run::Drain(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                Run::SettledDrain
            }
            settled @ (Run::Settled | Run::SettledDrain) => settled,
        }
    }

    fn refused(
        writer: &mut Writer<A, Codec>,
        execution: Execution<'_, '_>,
        expected: Option<Version>,
        submission: Submission<Backend::AllPosition, Backend::Error>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Execution {
            offer,
            stream,
            revision,
        } = execution;
        let result = match submission {
            Submission::Conflict { actual } => {
                writer.floor = writer.floor.max(actual);
                Resolution::Conflict { expected, actual }
            }
            Submission::StaleAuthority { current } => {
                let offered = writer.claim.epoch();
                let run = Self::check_epoch(offered, current).expect_err("native epoch differs");
                return run;
            }
            Submission::Regressed { actual } => Resolution::Regressed {
                floor: expected,
                actual,
            },
            Submission::Invalid(cause) => {
                return Run::Drain(Resolution::Inbox(cause));
            }
            Submission::Uncertain(cause) => Resolution::Uncertain(cause),
            Submission::StalePolicy(point) => {
                if let Err(run) = Self::check_writer(writer, point.epoch, point.head) {
                    return run;
                }
                if let Err(result) = Self::check_revision(writer, &point) {
                    return Run::Done(result);
                }
                match Self::classify(stream, offer, point, progress) {
                    Err(result) => result,
                    Ok(fresh) => Resolution::PolicyChanged {
                        expected: revision,
                        current: fresh.revision,
                    },
                }
            }
            Submission::Replayed(record) => {
                Self::replayed(offer.command, CommandLookup::Recorded(record), progress)
            }
            Submission::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            Submission::Committed(_) => unreachable!("confirmation consumes the prepared command"),
        };
        Run::Done(result)
    }

    fn replayed(
        command: &CommandOffer,
        lookup: CommandLookup<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> ResolutionOf<Backend, A, Codec, Authority> {
        match record::classify(command, lookup) {
            RecordedLookup::Matching(record) => Self::decode_record(record, progress),
            RecordedLookup::Unreadable(record) => {
                Resolution::Unreadable(RecordError::Format(record))
            }
            RecordedLookup::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            RecordedLookup::Missing => unreachable!("replay returns an original record"),
        }
    }
}
