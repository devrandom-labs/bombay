//! The Mnesis interpreter for the native durable Entity effect.

use core::cmp::Ordering;
use core::convert::Infallible;
use core::str;
use std::sync::Arc;

use core::marker::PhantomData;

use mnesis::{Aggregate, AggregateRoot, Version};
use mnesis_store::inbox::{
    CommandKey, CommandLookup, PolicyInbox, PolicyRevision, RecordedCommand,
};
use mnesis_store::{AppendError, RawEventStore, Store, StreamKey};

use crate::domain::durable::Horizon;
use crate::domain::placement::{LeaseLossRestriction, PeerHealth};
use crate::entity::durable::{DurablePort, Progress, SessionUpdate, sealed};
use crate::entity::{EntityId, HostIdentity, Scans};
use crate::ports::identity::{
    ActorName, DeploymentId, IdentityNameError, PrincipalAid, ProtocolName, ScopedActorId, TenantId,
};

use super::command::record::{self, MalformedRecord, RecordedLookup, UnreadableRecord};
use super::command::{self, Failure, ReceiptMismatch};
use super::ledger::{self, Fence, Point, Submission, Window};
use super::placement::{
    AdmissionRefusal, Assignment, AssignmentRequest, Assignments, FenceRefusal, Holder,
    PlacementClaim, PlacementScope,
};
use super::replay::{self, EventError, Quarantine, ReplayError};
use super::{
    AdvanceError, CommandGeneration, CommandOffer, ConfirmedAnswer, Decide, DeduplicationStop,
    DurabilityMode, DurableRequest, EventCodec, Hosted, HostingEpoch, InboxViolation, IssueError,
    OrdinaryCommandId, PolicyError, Receipts, RecordedEvidence, TransferError,
};

pub(crate) type IdOf<A> = <A as Aggregate>::Id;
type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;
type StoreErrorOf<Backend> = <Backend as RawEventStore>::Error;
type AuthorityErrorOf<A, Authority> = <Authority as Assignments<IdOf<A>>>::Error;
type AnswerOf<Backend, A> = ConfirmedAnswer<<A as Aggregate>::State, PositionOf<Backend>>;
pub(crate) type ResolutionOf<Backend, A, Codec, Authority> =
    Resolution<Backend, A, Codec, AuthorityErrorOf<A, Authority>>;

/// Trusted deployment configuration shared by issuance, receipt lookup and the writer.
/// Each family uses its own protocol name within the deployment, tenant and controller.
/// The aggregate ID's `AsRef<[u8]>` must be its stable, injective canonical representation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Namespace {
    deployment: DeploymentId,
    tenant: TenantId,
    family: ProtocolName,
    controller: PrincipalAid,
}

impl Namespace {
    #[must_use]
    pub const fn new(
        deployment: DeploymentId,
        tenant: TenantId,
        family: ProtocolName,
        controller: PrincipalAid,
    ) -> Self {
        Self {
            deployment,
            tenant,
            family,
            controller,
        }
    }

    /// Copy this namespace with `family` as its aggregate family name.
    #[must_use]
    pub fn with_family(&self, family: ProtocolName) -> Self {
        Self {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            family,
            controller: self.controller.clone(),
        }
    }

    /// Select the native stream key used by this port, including for migrations and backups.
    #[must_use]
    pub fn stream<Id: AsRef<[u8]>>(&self, id: &EntityId<Id>) -> StreamKey {
        let controller = self.controller.to_qb64();
        let mut key = b"bombay/durable/stream/v1\0".to_vec();
        for component in [
            self.deployment.as_str(),
            self.tenant.as_str(),
            self.family.as_str(),
            &controller,
        ] {
            key.extend_from_slice(&(component.len() as u64).to_be_bytes());
            key.extend_from_slice(component.as_bytes());
        }
        key.extend_from_slice(id.get().as_ref());
        StreamKey::from_bytes(key)
    }

    /// Select the exact placement row for this family's entity.
    ///
    /// # Errors
    /// Assigned IDs must be UTF-8 and fit the family's scoped actor name.
    pub fn placement<Id: AsRef<[u8]>>(
        &self,
        id: &EntityId<Id>,
    ) -> Result<PlacementScope, ScopeError> {
        self.textual_placement(id)
    }

    fn textual_placement<Id: AsRef<[u8]>, ProviderError>(
        &self,
        id: &EntityId<Id>,
    ) -> Result<PlacementScope, ScopeError<ProviderError>> {
        let id = str::from_utf8(id.get().as_ref()).map_err(ScopeError::Utf8)?;
        let family = self.family.as_str();
        let name = format!("{}:{family}:{id}", family.len());
        let name = ActorName::try_from(name.into_boxed_str()).map_err(ScopeError::Actor)?;
        Ok(PlacementScope {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            actor: ScopedActorId {
                controller: self.controller.clone(),
                name,
            },
        })
    }

    fn mapped<ProviderError>(
        &self,
        actor: ScopedActorId,
    ) -> Result<PlacementScope, ScopeError<ProviderError>> {
        if actor.controller != self.controller {
            return Err(ScopeError::Controller {
                expected: Box::new(self.controller.clone()),
                observed: Box::new(actor.controller),
            });
        }
        Ok(PlacementScope {
            deployment: self.deployment.clone(),
            tenant: self.tenant.clone(),
            actor,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ScopeError<ProviderError = Infallible> {
    #[error("the canonical ID is not a textual placement name")]
    Utf8(#[source] str::Utf8Error),
    #[error("the selected placement actor name is invalid")]
    Actor(IdentityNameError),
    #[error("the store has no configured placement scope")]
    Unscoped,
    #[error("the owner has no placement mapping for this ID")]
    Unmapped,
    #[error("the mapped actor belongs to another controller")]
    Controller {
        expected: Box<PrincipalAid>,
        observed: Box<PrincipalAid>,
    },
    #[error("the placement owner refused to resolve the ID")]
    PlacementMap(#[source] ProviderError),
}

/// How a configured assigned family selects its native stream key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AssignedKeys {
    /// The store is shared and uses the namespace's framed keys.
    Shared,
    /// Canonical IDs are existing injective keys in this scope's storage.
    Existing,
}

/// The writer authority and stable key format of an assigned store.
pub(crate) struct Assigned<Authority> {
    authority: Authority,
    keys: AssignedKeys,
}

impl<Authority> Assigned<Authority> {
    /// Select the authority owner and stable native key format for this store.
    pub(crate) const fn new(authority: Authority, keys: AssignedKeys) -> Self {
        Self { authority, keys }
    }
}

/// One configured event store, shared by every aggregate hosted on it.
pub(crate) struct FamilyPort<Backend, Codec, Authority> {
    pub(crate) store: Store<Backend>,
    pub(crate) codec: Codec,
    pub(crate) streams: Streams<Authority>,
}

/// How a configured store selects each Entity's native stream key.
pub(crate) enum Streams<Authority> {
    Dedicated,
    Shared {
        namespace: Namespace,
        mode: DurabilityMode<Assigned<Authority>>,
    },
}

impl<Authority> Streams<Authority> {
    fn key<Id: AsRef<[u8]>>(&self, id: &EntityId<Id>) -> StreamKey {
        match self {
            Self::Dedicated
            | Self::Shared {
                mode:
                    DurabilityMode::Assigned(Assigned {
                        keys: AssignedKeys::Existing,
                        ..
                    }),
                ..
            } => StreamKey::from_slice(id.get().as_ref()),
            Self::Shared { namespace, .. } => namespace.stream(id),
        }
    }
}

/// How one hosted aggregate partitions keys inside its configured event store.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum StreamScope {
    Dedicated,
    DedicatedFamily(ProtocolName),
    Namespaced(Namespace),
}

/// Driver-free durable port of one hosted aggregate. All admission and writes
/// share one Mnesis inbox.
///
/// The port needs exclusive guarded-write access to its stream namespace. Raw
/// appends and unguarded command writes bypass the retention and fencing checks.
pub(crate) struct Mnesis<Backend, A, Codec, Authority = Infallible> {
    family: Arc<FamilyPort<Backend, Codec, Authority>>,
    namespace: Option<Namespace>,
    dedicated_family: Option<ProtocolName>,
    receipts: Receipts,
    aggregate: PhantomData<fn() -> A>,
}

impl<Backend, A, Codec, Authority> Clone for Mnesis<Backend, A, Codec, Authority> {
    fn clone(&self) -> Self {
        Self {
            family: Arc::clone(&self.family),
            namespace: self.namespace.clone(),
            dedicated_family: self.dedicated_family.clone(),
            receipts: self.receipts,
            aggregate: PhantomData,
        }
    }
}

impl<Backend, A, Codec, Authority> Mnesis<Backend, A, Codec, Authority> {
    /// Host one aggregate on a configured store; replies are recorded.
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
        let (namespace, dedicated_family) = match (namespace_override, &family.streams) {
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
        };
        Self {
            family,
            namespace,
            dedicated_family,
            receipts: Receipts::Record,
            aggregate: PhantomData,
        }
    }

    pub(crate) fn stream_scope(&self) -> Option<StreamScope> {
        if matches!(
            self.family.streams,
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
        if let Some(namespace) = &self.namespace {
            return Some(StreamScope::Namespaced(namespace.clone()));
        }
        if let Some(name) = &self.dedicated_family {
            return Some(StreamScope::DedicatedFamily(name.clone()));
        }
        Some(StreamScope::Dedicated)
    }

    fn stream_key(&self, id: &EntityId<IdOf<A>>) -> StreamKey
    where
        A: Hosted,
    {
        if matches!(
            self.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(Assigned {
                    keys: AssignedKeys::Existing,
                    ..
                }),
                ..
            }
        ) {
            return StreamKey::from_slice(id.get().as_ref());
        }
        if let Some(namespace) = &self.namespace {
            return namespace.stream(id);
        }
        if let Some(name) = &self.dedicated_family {
            let family_bytes = name.as_str().as_bytes();
            let id_bytes = id.get().as_ref();
            let mut key = Vec::with_capacity(
                25 + core::mem::size_of::<u64>() + family_bytes.len() + id_bytes.len(),
            );
            key.extend_from_slice(b"bombay/durable/family/v1\0");
            key.extend_from_slice(&(family_bytes.len() as u64).to_be_bytes());
            key.extend_from_slice(family_bytes);
            key.extend_from_slice(id_bytes);
            return StreamKey::from_bytes(key);
        }
        self.family.streams.key(id)
    }

    /// Select recording before sharing the port with the Entity host.
    #[cfg(test)]
    pub(crate) const fn with_receipts(mut self, receipts: Receipts) -> Self {
        self.receipts = receipts;
        self
    }
}

impl<Backend: PolicyInbox, A: Hosted, Codec: EventCodec<A>, Authority>
    Mnesis<Backend, A, Codec, Authority>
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
        ledger::advance(self.family.store.raw(), &stream, &next).await
    }

    /// Open `first` on a pristine stream without bumping an already-opened policy.
    pub(crate) async fn open_initial(
        &self,
        id: &EntityId<IdOf<A>>,
        first: CommandGeneration,
    ) -> Result<(), AdvanceError<Backend::Error>> {
        let stream = self.stream_key(id);
        ledger::open_initial(self.family.store.raw(), &stream, first).await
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
        let read = ledger::read_policy(self.family.store.raw(), &stream, None)
            .await
            .map_err(IssueError::Read)?;
        if read.command.is_some() {
            return Err(IssueError::UnexpectedLookup);
        }
        let Window { current, .. } =
            Window::read(stream.as_bytes(), read.policy).map_err(IssueError::Policy)?;
        let generation = current.issued_through();
        if current.expired_through() == Some(generation) {
            return Err(IssueError::Closed {
                through: generation,
            });
        }
        ledger::issue(generation)
    }
}

/// Exact stored outcome evidence, preserved before decoding application results.
pub enum Evidence<Position> {
    Matching(record::MatchingRecord<Position>),
    Unreadable(UnreadableRecord<Position, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

/// A matching command record that could not be read back.
pub enum RecordError<Position> {
    Interrupted(RecordedCommand<Position>),
    Format(UnreadableRecord<Position, MalformedRecord>),
    Result(UnreadableRecord<Position, MalformedRecord>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

/// Whether the command ran, recovered an original result, or stopped with typed evidence.
pub enum Resolution<Backend: RawEventStore, A: Hosted, Codec: EventCodec<A>, AuthorityCause> {
    /// The guarded inbox committed the command.
    Committed {
        answer: AnswerOf<Backend, A>,
        receipt_check: Result<(), ReceiptMismatch>,
    },
    /// The aggregate refused the command; nothing was written.
    Rejected(A::Error),
    /// The current state, read under the writer's fence without writing.
    Current(A::State),
    /// The command was committed earlier; its recorded decision.
    Recovered(ConfirmedAnswer<(), PositionOf<Backend>>),
    /// The point read saw no record. An overlapping write or an omitted result
    /// can still have committed.
    Missing,
    Retention(DeduplicationStop<Evidence<Backend::AllPosition>>),
    Unreadable(RecordError<Backend::AllPosition>),
    Read(StoreErrorOf<Backend>),
    Policy {
        cause: PolicyError,
        observed: Option<Box<RecordedEvidence<Evidence<Backend::AllPosition>>>>,
    },
    PolicyChanged {
        expected: PolicyRevision,
        current: PolicyRevision,
    },
    Inbox(InboxViolation),
    Authority(AuthorityError<Backend::Error, AuthorityCause>),
    /// The attempt made no changes. An absent `actual` gives no head proof.
    Conflict {
        expected: Option<Version>,
        actual: Option<Version>,
    },
    Regressed {
        floor: Option<Version>,
        actual: Option<Version>,
    },
    ReplayRead {
        stream: StreamKey,
        cause: Backend::Error,
    },
    Quarantined(Arc<Quarantine<EventError<A, Codec>>>),
    Prepare(Failure<Codec, A>),
    /// A submission error whose precise store cause is still owned by the caller.
    Uncertain(AppendError<Backend::Error>),
}

/// Failure to acquire or retain the precise writer claim.
#[derive(Debug)]
pub enum AuthorityError<StoreError, ProviderError> {
    Scope(ScopeError<ProviderError>),
    PlacementMap(ProviderError),
    MissingHostIdentity,
    WrongDeployment {
        expected: DeploymentId,
        observed: DeploymentId,
    },
    Reserve(ProviderError),
    WrongScope {
        expected: PlacementScope,
        reservation: Box<Assignment>,
    },
    WrongTarget {
        expected: Holder,
        reservation: Box<Assignment>,
    },
    WrongFamily {
        expected: ProtocolName,
        reservation: Box<Assignment>,
    },
    WrongPrior {
        observed: Option<HostingEpoch>,
        reservation: Box<Assignment>,
    },
    Transfer {
        prior: Option<HostingEpoch>,
        reservation: Option<Box<Assignment>>,
        cause: TransferError<StoreError>,
    },
    Confirm {
        epoch: HostingEpoch,
        reservation: Box<Assignment>,
        cause: ProviderError,
    },
    WrongClaim {
        reservation: Box<Assignment>,
        observed: Box<PlacementClaim>,
    },
    Observe(ProviderError),
    Blocked {
        reason: AdmissionRefusal,
        authority: Result<(), FenceRefusal>,
    },
    Stale {
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    },
    EpochRegressed {
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    },
}

enum Claim {
    Local(HostingEpoch),
    Assigned(Box<AssignedClaim>),
}

struct AssignedClaim {
    exact: Arc<PlacementClaim>,
    continuity: Option<PeerHealth>,
}

impl Claim {
    fn epoch(&self) -> HostingEpoch {
        match self {
            Self::Local(epoch) => *epoch,
            Self::Assigned(claim) => claim.exact.epoch,
        }
    }
}

enum Cache<A: Hosted, Codec: EventCodec<A>> {
    Reload,
    Ready(AggregateRoot<A>),
    Quarantined(Arc<Quarantine<EventError<A, Codec>>>),
}

struct Writer<A: Hosted, Codec: EventCodec<A>> {
    claim: Claim,
    floor: Option<Version>,
    revision: PolicyRevision,
    cache: Cache<A, Codec>,
}

impl<A: Hosted, Codec: EventCodec<A>> Writer<A, Codec> {
    fn discard_behind_floor(&mut self) {
        if matches!(&self.cache, Cache::Ready(root) if root.version() < self.floor) {
            self.cache = Cache::Reload;
        }
    }
}

/// State owned by one native activation.
pub(crate) struct Session<A: Hosted, Codec: EventCodec<A>> {
    id: EntityId<IdOf<A>>,
    stream: StreamKey,
    writer: Option<Writer<A, Codec>>,
}

struct Offer<'offer> {
    command: &'offer CommandOffer,
    key: CommandKey,
}

struct Fresh {
    epoch: Option<HostingEpoch>,
    head: Option<Version>,
    revision: PolicyRevision,
}

struct WriterTarget<'scope> {
    scope: &'scope PlacementScope,
    holder: &'scope Holder,
}

struct SelectedScope {
    placement: PlacementScope,
}

enum Run<Result> {
    Done(Result),
    Drain(Result),
    Settled,
    SettledDrain,
}

type RunOf<Backend, A, Codec, Authority> = Run<ResolutionOf<Backend, A, Codec, Authority>>;
type ClaimResult<Backend, A, Authority> =
    Result<Claim, AuthorityError<StoreErrorOf<Backend>, AuthorityErrorOf<A, Authority>>>;

impl<Backend, A, Codec, Authority> sealed::Sealed for Mnesis<Backend, A, Codec, Authority> {}

impl<Backend, A, Codec, Authority> DurablePort for Mnesis<Backend, A, Codec, Authority>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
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
        let run = match request {
            DurableRequest::Read => self.current(&mut session, progress).await,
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
        };
        match run {
            Run::Done(result) => {
                progress.settle(result);
                if let Some(writer) = session.writer.as_mut() {
                    writer.discard_behind_floor();
                }
                SessionUpdate::Resume(session)
            }
            Run::Drain(result) => {
                progress.settle(result);
                SessionUpdate::Drain
            }
            Run::Settled => SessionUpdate::Resume(session),
            Run::SettledDrain => SessionUpdate::Drain,
        }
    }
}

impl<Backend, A, Codec, Authority> Mnesis<Backend, A, Codec, Authority>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn select_scope(
        &self,
        id: &EntityId<IdOf<A>>,
    ) -> Result<SelectedScope, ScopeError<Authority::Error>> {
        let Some(namespace) = &self.namespace else {
            return Err(ScopeError::Unscoped);
        };
        let placement = match &self.family.streams {
            Streams::Dedicated
            | Streams::Shared {
                mode: DurabilityMode::Local,
                ..
            } => namespace.textual_placement(id)?,
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            } => {
                match assigned
                    .authority
                    .placement(id.get())
                    .map_err(ScopeError::PlacementMap)?
                {
                    Some(actor) => namespace.mapped(actor)?,
                    None if assigned.keys == AssignedKeys::Shared => {
                        namespace.textual_placement(id)?
                    }
                    None => return Err(ScopeError::Unmapped),
                }
            }
        };
        Ok(SelectedScope { placement })
    }

    fn check_scope(
        &self,
        id: &EntityId<IdOf<A>>,
        host: Option<&HostIdentity>,
    ) -> Result<Option<PlacementScope>, AuthorityError<Backend::Error, Authority::Error>> {
        let assigned = matches!(
            self.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(_),
                ..
            }
        );
        if !assigned {
            return Ok(None);
        }
        if let Some(namespace) = &self.namespace
            && let Some(host) = host
            && host.deployment != namespace.deployment
        {
            return Err(AuthorityError::WrongDeployment {
                expected: namespace.deployment.clone(),
                observed: host.deployment.clone(),
            });
        }
        let scope = self.select_scope(id).map_err(|cause| match cause {
            ScopeError::PlacementMap(error) => AuthorityError::PlacementMap(error),
            other => AuthorityError::Scope(other),
        })?;
        Ok(Some(scope.placement))
    }

    async fn point(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> PointResult<Backend, A, Codec, Authority> {
        let read = ledger::read_policy(self.family.store.raw(), stream, Some(key))
            .await
            .map_err(Resolution::Read)?;
        Point::keyed(read).map_err(Resolution::Inbox)
    }

    fn classify(
        stream: &StreamKey,
        offer: &Offer<'_>,
        point: Point<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> FreshResult<Backend, A, Codec, Authority> {
        let Point {
            epoch,
            head,
            policy,
            lookup,
        } = point;
        let evidence = match record::classify(offer.command, lookup) {
            RecordedLookup::Missing => None,
            RecordedLookup::ConflictingPayload => Some(RecordedEvidence::ConflictingPayload),
            RecordedLookup::Matching(record) => {
                if record.recorded().receipt.version > head {
                    Some(RecordedEvidence::Unreadable(Evidence::Head {
                        head,
                        record: record.into_recorded(),
                    }))
                } else {
                    Some(RecordedEvidence::Matching(Evidence::Matching(record)))
                }
            }
            RecordedLookup::Unreadable(record) => {
                Some(RecordedEvidence::Unreadable(Evidence::Unreadable(record)))
            }
        };
        let window = match Window::read(stream.as_bytes(), policy) {
            Ok(window) => window,
            Err(cause) => {
                return Err(Resolution::Policy {
                    cause,
                    observed: evidence.map(Box::new),
                });
            }
        };
        let generation = offer.command.id().get().generation();
        match window.current.classify_recorded(generation, evidence) {
            None => Ok(Fresh {
                epoch,
                head,
                revision: window.revision,
            }),
            Some(DeduplicationStop::DuplicateRecorded(Evidence::Matching(record))) => {
                Err(Self::decode_record(record, progress))
            }
            Some(DeduplicationStop::Unreadable(Evidence::Unreadable(record))) => {
                Err(Resolution::Unreadable(RecordError::Format(record)))
            }
            Some(DeduplicationStop::Unreadable(Evidence::Head { head, record })) => {
                Err(Resolution::Unreadable(RecordError::Head { head, record }))
            }
            Some(stop) => Err(Resolution::Retention(stop)),
        }
    }

    fn decode_record(
        record: record::MatchingRecord<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> ResolutionOf<Backend, A, Codec, Authority> {
        progress.settle(Resolution::Unreadable(RecordError::Interrupted(
            record.recorded().clone(),
        )));
        match record.decode() {
            Ok(answer) => Resolution::Recovered(answer),
            Err(cause) => Resolution::Unreadable(RecordError::Result(cause)),
        }
    }

    async fn claim(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        prior: Option<HostingEpoch>,
        target: Option<WriterTarget<'_>>,
    ) -> ClaimResult<Backend, A, Authority> {
        let store = self.family.store.raw();
        let (
            Some(namespace),
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            },
        ) = (&self.namespace, &self.family.streams)
        else {
            return ledger::transfer(store, stream, prior)
                .await
                .map(Claim::Local)
                .map_err(|cause| AuthorityError::Transfer {
                    prior,
                    reservation: None,
                    cause,
                });
        };
        let WriterTarget { scope, holder } = target.ok_or(AuthorityError::MissingHostIdentity)?;
        let reservation = assigned
            .authority
            .reserve(AssignmentRequest {
                id: id.get(),
                scope,
                holder,
                family: &namespace.family,
            })
            .await
            .map_err(AuthorityError::Reserve)?;
        if &reservation.target().scope != scope {
            return Err(AuthorityError::WrongScope {
                expected: scope.clone(),
                reservation: Box::new(reservation),
            });
        }
        if &reservation.target().holder != holder {
            return Err(AuthorityError::WrongTarget {
                expected: holder.clone(),
                reservation: Box::new(reservation),
            });
        }
        let family = &namespace.family;
        if reservation.family() != family {
            return Err(AuthorityError::WrongFamily {
                expected: family.clone(),
                reservation: Box::new(reservation),
            });
        }
        if reservation.prior() != prior {
            return Err(AuthorityError::WrongPrior {
                observed: prior,
                reservation: Box::new(reservation),
            });
        }
        let epoch = match ledger::transfer(store, stream, prior).await {
            Ok(epoch) => epoch,
            Err(cause) => {
                return Err(AuthorityError::Transfer {
                    prior,
                    reservation: Some(Box::new(reservation)),
                    cause,
                });
            }
        };
        let claim = match assigned.authority.confirm(reservation.clone(), epoch).await {
            Ok(claim) => claim,
            Err(cause) => {
                return Err(AuthorityError::Confirm {
                    epoch,
                    reservation: Box::new(reservation),
                    cause,
                });
            }
        };
        if &claim != reservation.target() || claim.epoch != epoch {
            return Err(AuthorityError::WrongClaim {
                reservation: Box::new(reservation),
                observed: Box::new(claim),
            });
        }
        let exact = Arc::new(claim);
        let continuity = Some(reservation.continuity(PeerHealth::new(Arc::clone(&exact))));
        Ok(Claim::Assigned(Box::new(AssignedClaim {
            exact,
            continuity,
        })))
    }

    async fn admit(&self, claim: &mut Claim) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        let (
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            },
            Claim::Assigned(claim),
        ) = (&self.family.streams, claim)
        else {
            return Ok(());
        };
        let read = assigned
            .authority
            .observe(&claim.exact)
            .await
            .map_err(|cause| Run::Done(Resolution::Authority(AuthorityError::Observe(cause))))?;
        let observation = read.check(
            claim
                .continuity
                .take()
                .expect("the admitted claim owns its continuity"),
        );
        let definitive = observation.health.loss().is_some();
        claim.continuity = Some(observation.health);
        let restriction = observation.restriction;
        match restriction {
            LeaseLossRestriction::Admit => Ok(()),
            LeaseLossRestriction::Blocked { reason, authority } => {
                let definitive = definitive || matches!(reason, AdmissionRefusal::Retired);
                let result = Resolution::Authority(AuthorityError::Blocked { reason, authority });
                Err(if definitive {
                    Run::Drain(result)
                } else {
                    Run::Done(result)
                })
            }
        }
    }
}

type ProgressOf<Backend, A, Codec, Authority> =
    Progress<ResolutionOf<Backend, A, Codec, Authority>>;

type FreshResult<Backend, A, Codec, Authority> =
    Result<Fresh, ResolutionOf<Backend, A, Codec, Authority>>;
type PointResult<Backend, A, Codec, Authority> =
    Result<Point<PositionOf<Backend>>, ResolutionOf<Backend, A, Codec, Authority>>;

#[derive(Clone, Copy)]
struct Execution<'command, 'session> {
    offer: &'command Offer<'command>,
    stream: &'session StreamKey,
    revision: PolicyRevision,
}

impl<Backend, A, Codec, Authority> Mnesis<Backend, A, Codec, Authority>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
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
        let point = match self.point(stream, offer.key).await {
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
                let writer = unloaded.insert(Writer {
                    claim,
                    floor: fresh.head,
                    revision: fresh.revision,
                    cache: Cache::Reload,
                });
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
        self.attempt(writer, execution, command, progress).await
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
            return match replay::replay(
                &self.family.store,
                &self.family.codec,
                id.get().clone(),
                stream,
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

    fn check_writer(
        writer: &mut Writer<A, Codec>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<Backend, A, Codec, Authority>> {
        Self::check_epoch(writer.claim.epoch(), current)?;
        if head < writer.floor {
            return Err(Run::Done(Resolution::Regressed {
                floor: writer.floor,
                actual: head,
            }));
        }
        writer.floor = head;
        Ok(())
    }

    fn check_point<Command: ?Sized>(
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

    fn check_revision(
        writer: &mut Writer<A, Codec>,
        point: &Point<Backend::AllPosition>,
    ) -> Result<(), ResolutionOf<Backend, A, Codec, Authority>> {
        if let Some(policy) = &point.policy {
            let current = policy.revision;
            if current.get() < writer.revision.get() {
                return Err(Resolution::Inbox(InboxViolation::PolicyRegressed {
                    floor: writer.revision,
                    current,
                }));
            }
            writer.revision = current;
        }
        Ok(())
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

    async fn load(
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
        let root = match replay::replay(
            &self.family.store,
            &self.family.codec,
            id.get().clone(),
            stream,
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

    async fn attempt(
        &self,
        writer: &mut Writer<A, Codec>,
        execution: Execution<'_, '_>,
        command: Box<dyn Decide<A>>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Execution {
            offer,
            stream,
            revision,
        } = execution;
        let Cache::Ready(root) = &mut writer.cache else {
            unreachable!("attempt requires the verified root");
        };
        let prepared = match command::prepare(
            root,
            &self.family.codec,
            offer.command,
            command,
            self.receipts,
        ) {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(cause)) => return Run::Done(Resolution::Rejected(cause)),
            Err(cause) => return Run::Done(Resolution::Prepare(cause)),
        };
        if let Err(run) = self.admit(&mut writer.claim).await {
            return run;
        }
        let epoch = writer.claim.epoch();
        let write = prepared.write();
        let expected = write.expected;
        let fence = Fence {
            key: offer.key,
            revision,
            epoch,
        };
        progress.submitted();
        let result = ledger::submit(self.family.store.raw(), stream, fence, write).await;
        if let Submission::Committed(receipt) = result {
            let confirmed = prepared.confirm(receipt);
            let receipt_check = confirmed.cache.as_ref().map(drop).map_err(|cause| *cause);
            let version = confirmed.answer.receipt.version;
            progress.settle(Resolution::Committed {
                answer: confirmed.answer,
                receipt_check,
            });
            match confirmed.cache {
                Ok(cache) => {
                    writer.floor = version;
                    if cache.apply().is_err() {
                        writer.cache = Cache::Reload;
                    }
                }
                Err(_) => writer.cache = Cache::Reload,
            }
            return Run::Settled;
        }
        let discarded = prepared.discard();
        let replacement = match &result {
            Submission::StaleAuthority { .. } | Submission::StalePolicy(_) => None,
            _ => Some(Cache::Reload),
        };
        let run = Self::refused(writer, execution, expected, result, progress);
        let settled = Self::settle_refusal(run, progress);
        if let Some(replacement) = replacement {
            writer.cache = replacement;
        } else {
            writer.discard_behind_floor();
        }
        drop(discarded);
        settled
    }

    fn settle_refusal(
        run: RunOf<Backend, A, Codec, Authority>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        match run {
            Run::Done(result) => {
                progress.settle(result);
                Run::Settled
            }
            Run::Drain(result) => {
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
