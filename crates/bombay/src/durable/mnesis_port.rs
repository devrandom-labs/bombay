//! The Mnesis interpreter for the native durable Entity effect.

use core::cmp::Ordering;
use core::convert::Infallible;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis::{Aggregate, Version};
use mnesis_store::inbox::{CommandKey, PolicyInbox, PolicyRevision};
use mnesis_store::{RawEventStore, StreamKey};
use parking_lot::Mutex;

use crate::domain::durable::Horizon;
use crate::entity::EntityId;
use crate::entity::durable::{DurablePort, Progress, SessionUpdate, sealed};
use crate::ports::identity::ProtocolName;
use crate::ports::outbox::OwnedStreamScope;

use super::ledger::{self, Point, Window};
pub use super::mnesis_types::{AuthorityError, Evidence, RecordError, Resolution};
pub(super) use super::mnesis_types::{Cache, Claim, Writer};
pub(crate) use super::namespace::{Assigned, FamilyPort, StreamScope, Streams};
pub use super::namespace::{AssignedKeys, Namespace, ScopeError};
use super::outbox::{MnesisOutbox, OutboxStreamAddressing};
use super::placement::{Assignments, Holder, PlacementScope};
use super::reminder::{self, MnesisReminders, ScopeCacheState};
use super::replay::{NoSnapshots, SnapshotPolicy};
use super::{
    AdvanceError, CommandGeneration, CommandOffer, Decide, DurabilityMode, DurableRequest,
    EventCodec, Hosted, HostingEpoch, InboxViolation, IssueError, OrdinaryCommandId, Receipts,
};

mod attempt;
mod read;

pub(super) const FIRST_GENERATION: CommandGeneration = CommandGeneration::new(NonZeroU64::MIN);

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
            DurableRequest::Version => self.version(&mut session, progress).await,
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
}
