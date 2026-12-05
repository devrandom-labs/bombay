//! The Mnesis interpreter for the native durable Entity effect.

use core::cmp::Ordering;
use core::convert::Infallible;
use core::str;
use std::sync::Arc;

use mnesis::{Aggregate, AggregateRoot, Version};
use mnesis_store::inbox::{
    CommandKey, CommandLookup, PolicyInbox, PolicyRevision, RecordedCommand,
};
use mnesis_store::{AppendError, RawEventStore, Store, StreamKey};

use crate::domain::durable::Horizon;
use crate::domain::placement::{LeaseLossRestriction, PeerHealth};
use crate::entity::durable::{DurablePort, DurableScope, Progress, SessionUpdate, sealed};
use crate::entity::{EntityId, HostIdentity, Scans};
use crate::ports::identity::{
    ActorName, DeploymentId, IdentityNameError, PrincipalAid, ProtocolName, ScopedActorId, TenantId,
};

use super::command::record::{self, MalformedRecord, RecordedLookup, UnreadableRecord};
use super::command::{self, ConfirmedAnswer, Failure, FamilyDecision, ReceiptMismatch};
use super::ledger::{self, AdoptionError, Fence, LegacyStream, Point, Submission, Window};
use super::placement::{
    AdmissionRefusal, Assignment, AssignmentRequest, Assignments, FenceRefusal, Holder,
    PlacementClaim, PlacementScope,
};
use super::replay::{self, EventError, Quarantine, ReplayError};
use super::{
    AdvanceError, CommandGeneration, CommandOffer, DeduplicationStop, DurabilityMode,
    DurableRequest, HostingEpoch, InboxViolation, IssueError, Model, OrdinaryCommandId,
    PolicyError, Receipts, RecordedEvidence, Retry, TransferError,
};

pub(super) type IdOf<Family, const EXTRA: usize> =
    <<Family as Model<EXTRA>>::Aggregate as Aggregate>::Id;
type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;
type StoreErrorOf<Backend> = <Backend as RawEventStore>::Error;
type AuthorityErrorOf<Family, Authority, const EXTRA: usize> =
    <Authority as Assignments<IdOf<Family, EXTRA>>>::Error;
type AnswerOf<Backend, Family, const EXTRA: usize> =
    ConfirmedAnswer<FamilyDecision<Family, EXTRA>, PositionOf<Backend>>;
type OutcomeOf<Backend, Family, Authority, const EXTRA: usize> =
    Outcome<Resolution<Backend, Family, AuthorityErrorOf<Family, Authority, EXTRA>, EXTRA>>;

/// Trusted deployment configuration shared by issuance, receipt lookup and the writer.
/// Each family uses its own protocol name within the deployment, tenant and controller.
/// The aggregate ID's `AsRef<[u8]>` must be its stable, injective canonical representation.
#[derive(Clone, Debug)]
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
    #[error("the descriptor belongs to another family")]
    DifferentFamily,
    #[error("the descriptor belongs to another Entity")]
    DifferentEntity,
    #[error("the descriptor's placement scope has changed")]
    Changed {
        expected: Box<PlacementScope>,
        observed: Box<PlacementScope>,
    },
}

/// How a configured assigned family selects its native stream key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AssignedKeys {
    /// The store is shared and uses the namespace's framed keys.
    Shared,
    /// Canonical IDs are existing injective keys in this scope's storage.
    Existing,
}

pub struct Assigned<Authority> {
    authority: Authority,
    keys: AssignedKeys,
}

impl<Authority> Assigned<Authority> {
    /// Select the authority owner and stable native key format for this family.
    pub const fn new(authority: Authority, keys: AssignedKeys) -> Self {
        Self { authority, keys }
    }
}

struct FamilyPort<Backend, Family, Authority> {
    store: Store<Backend>,
    model: Family,
    streams: Streams<Authority>,
}

enum Streams<Authority> {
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

/// Driver-free durable Entity port. All admission and writes share one Mnesis inbox.
///
/// Give this port exclusive guarded-write access to its stream namespace. Raw appends and
/// unguarded command writes bypass the retention and fencing checks.
///
/// ```
/// use bombay::durable::{DurableRequest, Mnesis, Model};
/// use bombay::entity::durable::DurablePort;
/// use mnesis_store::{Store, inbox::PolicyInbox};
///
/// fn port<Backend, Family>(
///     store: Store<Backend>,
///     model: Family,
/// ) -> impl DurablePort<Request = DurableRequest>
/// where
///     Backend: PolicyInbox + 'static,
///     Family: Model,
/// {
///     Mnesis::local(store, model)
/// }
/// ```
pub struct Mnesis<Backend, Family, Authority = Infallible, const EXTRA: usize = 0> {
    family: Arc<FamilyPort<Backend, Family, Authority>>,
    receipts: Receipts,
}

impl<Backend, Family, Authority, const EXTRA: usize> Clone
    for Mnesis<Backend, Family, Authority, EXTRA>
{
    fn clone(&self) -> Self {
        Self {
            family: Arc::clone(&self.family),
            receipts: self.receipts,
        }
    }
}

impl<Backend, Family, const EXTRA: usize> Mnesis<Backend, Family, Infallible, EXTRA> {
    /// Use the aggregate ID's canonical bytes as the native stream key.
    ///
    /// The store must be dedicated to this scope, or its IDs must already include
    /// every scope component needed for isolation. One local administrator owns
    /// the writer namespace. Replies are recorded by default.
    #[must_use]
    pub fn local(store: Store<Backend>, model: Family) -> Self {
        Self {
            family: Arc::new(FamilyPort {
                store,
                model,
                streams: Streams::Dedicated,
            }),
            receipts: Receipts::Record,
        }
    }

    /// Partition a shared store by the explicitly configured scope.
    #[must_use]
    pub fn scoped_local(store: Store<Backend>, model: Family, namespace: Namespace) -> Self {
        Self::new(
            store,
            model,
            namespace,
            DurabilityMode::Local,
            Receipts::Record,
        )
    }
}

impl<Backend, Family, Authority, const EXTRA: usize> Mnesis<Backend, Family, Authority, EXTRA> {
    /// Install the model against a scoped store and an explicit writer mode.
    #[must_use]
    pub fn new(
        store: Store<Backend>,
        model: Family,
        namespace: Namespace,
        mode: DurabilityMode<Assigned<Authority>>,
        receipts: Receipts,
    ) -> Self {
        Self {
            family: Arc::new(FamilyPort {
                store,
                model,
                streams: Streams::Shared { namespace, mode },
            }),
            receipts,
        }
    }

    /// Install a family whose writer requires the live host's authenticated identity.
    /// Use existing keys only for injective IDs already isolated to the owning scope.
    #[must_use]
    pub fn assigned(
        store: Store<Backend>,
        model: Family,
        namespace: Namespace,
        authority: Authority,
        keys: AssignedKeys,
    ) -> Self {
        Self::new(
            store,
            model,
            namespace,
            DurabilityMode::Assigned(Assigned::new(authority, keys)),
            Receipts::Record,
        )
    }

    /// Select recording before sharing the port with the Entity host.
    #[must_use]
    pub fn with_receipts(mut self, receipts: Receipts) -> Self {
        self.receipts = receipts;
        self
    }
}

impl<Backend: PolicyInbox, Family: Model<EXTRA>, Authority, const EXTRA: usize>
    Mnesis<Backend, Family, Authority, EXTRA>
{
    /// Adopt the initial policy of a pre-existing native stream under exclusive maintenance.
    ///
    /// The migration owner must quiesce legacy and raw writers, issuers, old holders,
    /// and queued offers. The attestation binds the native key, observed head and
    /// epoch, and reconciled issuance and expiry. The native compare checks policy
    /// absence only. The owner supplies exclusion over history and authority.
    ///
    /// # Errors
    /// Returns exact mismatches and failures. An uncertain compare retains the
    /// original cause and a fresh authoritative observation or its original error.
    pub async fn adopt_existing(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
        attested: &LegacyStream,
    ) -> Result<PolicyRevision, AdoptionError<Backend::Error>> {
        ledger::adopt(
            self.family.store.raw(),
            self.family.streams.key(id),
            attested,
        )
        .await
    }

    /// Install a window on a pristine stream or advance the existing window monotonically.
    ///
    /// # Errors
    /// Returns the authoritative refusal, a read error, or an uncertain compare-and-set.
    pub async fn advance(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
        issued: CommandGeneration,
        expired: Option<CommandGeneration>,
    ) -> Result<PolicyRevision, AdvanceError<Backend::Error>> {
        let stream = self.family.streams.key(id);
        let next =
            Horizon::new(stream.as_bytes(), issued, expired).map_err(AdvanceError::Invalid)?;
        ledger::advance(self.family.store.raw(), &stream, &next).await
    }

    /// Issue a random ordinary identity from the current durable issuance generation.
    ///
    /// # Errors
    /// The current window must be readable and open. System randomness errors are retained.
    pub async fn issue(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
    ) -> Result<OrdinaryCommandId, IssueError<Backend::Error>> {
        let stream = self.family.streams.key(id);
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

/// Result type carried by a native call to a Mnesis port.
pub type ResultOf<Backend, Family, Authority = Infallible, const EXTRA: usize = 0> =
    OutcomeOf<Backend, Family, Authority, EXTRA>;

/// Definitive or uncertain evidence correlated with the complete original offer.
pub struct Outcome<Result> {
    pub offer: CommandOffer,
    pub stream: StreamKey,
    pub result: Result,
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

pub enum RecordError<Position, DecodeError> {
    Interrupted(RecordedCommand<Position>),
    Format(UnreadableRecord<Position, MalformedRecord>),
    Result(UnreadableRecord<Position, DecodeError>),
    Head {
        head: Option<Version>,
        record: RecordedCommand<Position>,
    },
}

/// Whether the command ran, recovered an original result, or stopped with typed evidence.
pub enum Resolution<
    Backend: RawEventStore,
    Family: Model<EXTRA>,
    AuthorityCause,
    const EXTRA: usize = 0,
> {
    Committed {
        answer: AnswerOf<Backend, Family, EXTRA>,
        receipt_check: Result<(), ReceiptMismatch>,
    },
    Recovered(AnswerOf<Backend, Family, EXTRA>),
    /// The point read saw no record. An overlapping write or an omitted result
    /// can still have committed.
    Missing,
    Retention(DeduplicationStop<Evidence<Backend::AllPosition>>),
    Unreadable(RecordError<Backend::AllPosition, Family::ResultError>),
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
        attempts: u8,
    },
    Regressed {
        floor: Option<Version>,
        actual: Option<Version>,
    },
    ReplayRead {
        stream: StreamKey,
        cause: Backend::Error,
    },
    Quarantined(Arc<Quarantine<EventError<Family, EXTRA>>>),
    Prepare(Failure<Family, EXTRA>),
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

enum Cache<Family: Model<EXTRA>, const EXTRA: usize> {
    Reload,
    Ready(AggregateRoot<Family::Aggregate>),
    Quarantined(Arc<Quarantine<EventError<Family, EXTRA>>>),
}

struct Writer<Family: Model<EXTRA>, const EXTRA: usize> {
    claim: Claim,
    floor: Option<Version>,
    revision: PolicyRevision,
    cache: Cache<Family, EXTRA>,
}

impl<Family: Model<EXTRA>, const EXTRA: usize> Writer<Family, EXTRA> {
    fn discard_behind_floor(&mut self) {
        if matches!(&self.cache, Cache::Ready(root) if root.version() < self.floor) {
            self.cache = Cache::Reload;
        }
    }
}

/// State owned by one native activation.
pub struct Session<Family: Model<EXTRA>, const EXTRA: usize> {
    id: EntityId<IdOf<Family, EXTRA>>,
    stream: StreamKey,
    writer: Option<Writer<Family, EXTRA>>,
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

struct SelectedScope<'scope> {
    placement: PlacementScope,
    family: &'scope ProtocolName,
}

enum Run<Result> {
    Done(Result),
    Drain(Result),
    Settled,
    SettledDrain,
}

type ResolutionOf<Backend, Family, Authority, const EXTRA: usize> =
    Resolution<Backend, Family, AuthorityErrorOf<Family, Authority, EXTRA>, EXTRA>;
type RunOf<Backend, Family, Authority, const EXTRA: usize> =
    Run<ResolutionOf<Backend, Family, Authority, EXTRA>>;
type ClaimResult<Backend, Family, Authority, const EXTRA: usize> = Result<
    Claim,
    AuthorityError<StoreErrorOf<Backend>, AuthorityErrorOf<Family, Authority, EXTRA>>,
>;

impl<Backend, Family, Authority, const EXTRA: usize> sealed::Sealed
    for Mnesis<Backend, Family, Authority, EXTRA>
{
}

impl<Backend, Family, Authority, const EXTRA: usize> DurablePort
    for Mnesis<Backend, Family, Authority, EXTRA>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
{
    type Id = IdOf<Family, EXTRA>;
    type Request = DurableRequest;
    type Outcome = OutcomeOf<Backend, Family, Authority, EXTRA>;
    type Session = Session<Family, EXTRA>;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session {
        let stream = self.family.streams.key(&id);
        Session {
            id,
            stream,
            writer: None,
        }
    }

    async fn execute(
        &self,
        mut session: Self::Session,
        request: DurableRequest,
        progress: &mut Progress<Self::Outcome>,
    ) -> SessionUpdate<Self::Session> {
        let (command, retry) = match request {
            DurableRequest::Recover(command) => (command, None),
            DurableRequest::Execute { offer, retry } => (offer, Some(retry)),
        };
        let offer = Offer {
            key: ledger::key(&session.stream, &command),
            command: &command,
        };
        match self.run(&mut session, &offer, retry, progress).await {
            Run::Done(result) => {
                progress.settle(Outcome {
                    offer: command,
                    stream: session.stream.clone(),
                    result,
                });
                if let Some(writer) = session.writer.as_mut() {
                    writer.discard_behind_floor();
                }
                SessionUpdate::Resume(session)
            }
            Run::Drain(result) => {
                progress.settle(Outcome {
                    offer: command,
                    stream: session.stream,
                    result,
                });
                SessionUpdate::Drain
            }
            Run::Settled => SessionUpdate::Resume(session),
            Run::SettledDrain => SessionUpdate::Drain,
        }
    }
}

impl<Backend, Family, Authority, const EXTRA: usize> Mnesis<Backend, Family, Authority, EXTRA>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
{
    pub(super) fn target_scope(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
    ) -> Result<DurableScope, ScopeError<Authority::Error>> {
        let scope = self.select_scope(id)?;
        Ok(DurableScope {
            placement: scope.placement,
            family: scope.family.clone(),
            entity: id.get().as_ref().into(),
        })
    }

    fn select_scope(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
    ) -> Result<SelectedScope<'_>, ScopeError<Authority::Error>> {
        let Streams::Shared { namespace, mode } = &self.family.streams else {
            return Err(ScopeError::Unscoped);
        };
        let placement = match mode {
            DurabilityMode::Local => namespace.textual_placement(id)?,
            DurabilityMode::Assigned(assigned) => {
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
        Ok(SelectedScope {
            placement,
            family: &namespace.family,
        })
    }

    pub(super) fn same_family(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.family, &other.family)
    }

    fn check_scope(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
        host: Option<&HostIdentity>,
        target: Option<&DurableScope>,
    ) -> Result<Option<PlacementScope>, AuthorityError<Backend::Error, Authority::Error>> {
        let assigned = matches!(
            self.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(_),
                ..
            }
        );
        if !assigned && target.is_none() {
            return Ok(None);
        }
        if let Streams::Shared { namespace, .. } = &self.family.streams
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
        if let Some(target) = target {
            if host.is_none() {
                return Err(AuthorityError::MissingHostIdentity);
            }
            target
                .check(&scope.placement, scope.family, id.get().as_ref())
                .map_err(AuthorityError::Scope)?;
        }
        Ok(Some(scope.placement))
    }

    async fn point(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> PointResult<Backend, Family, Authority, EXTRA> {
        let read = ledger::read_policy(self.family.store.raw(), stream, Some(key))
            .await
            .map_err(Resolution::Read)?;
        Point::keyed(read).map_err(Resolution::Inbox)
    }

    fn classify(
        &self,
        stream: &StreamKey,
        offer: &Offer<'_>,
        point: Point<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> FreshResult<Backend, Family, Authority, EXTRA> {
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
                Err(self.decode_record(stream, offer.command, record, progress))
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
        &self,
        stream: &StreamKey,
        offer: &CommandOffer,
        record: record::MatchingRecord<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> ResolutionOf<Backend, Family, Authority, EXTRA> {
        progress.settle(Outcome {
            offer: offer.clone(),
            stream: stream.clone(),
            result: Resolution::Unreadable(RecordError::Interrupted(record.recorded().clone())),
        });
        match record.decode(&self.family.model) {
            Ok(answer) => Resolution::Recovered(answer),
            Err(cause) => Resolution::Unreadable(RecordError::Result(cause)),
        }
    }

    async fn claim(
        &self,
        id: &EntityId<IdOf<Family, EXTRA>>,
        stream: &StreamKey,
        prior: Option<HostingEpoch>,
        target: Option<WriterTarget<'_>>,
    ) -> ClaimResult<Backend, Family, Authority, EXTRA> {
        let store = self.family.store.raw();
        let Streams::Shared {
            namespace,
            mode: DurabilityMode::Assigned(assigned),
        } = &self.family.streams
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

    async fn admit(
        &self,
        claim: &mut Claim,
    ) -> Result<(), RunOf<Backend, Family, Authority, EXTRA>> {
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

type ProgressOf<Backend, Family, Authority, const EXTRA: usize> =
    Progress<OutcomeOf<Backend, Family, Authority, EXTRA>>;

enum Attempt<Result> {
    End(Run<Result>),
    Conflict {
        expected: Option<Version>,
        actual: Option<Version>,
    },
}

type AttemptOf<Backend, Family, Authority, const EXTRA: usize> =
    Attempt<ResolutionOf<Backend, Family, Authority, EXTRA>>;
type FreshResult<Backend, Family, Authority, const EXTRA: usize> =
    Result<Fresh, ResolutionOf<Backend, Family, Authority, EXTRA>>;
type PointResult<Backend, Family, Authority, const EXTRA: usize> =
    Result<Point<PositionOf<Backend>>, ResolutionOf<Backend, Family, Authority, EXTRA>>;

#[derive(Clone, Copy)]
struct Execution<'command, 'session> {
    offer: &'command Offer<'command>,
    stream: &'session StreamKey,
    revision: PolicyRevision,
    attempts: u8,
}

impl<Backend, Family, Authority, const EXTRA: usize> Mnesis<Backend, Family, Authority, EXTRA>
where
    Backend: PolicyInbox + 'static,
    Family: Model<EXTRA>,
    Authority: Assignments<IdOf<Family, EXTRA>>,
{
    async fn run(
        &self,
        session: &mut Session<Family, EXTRA>,
        offer: &Offer<'_>,
        retry: Option<Retry>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> RunOf<Backend, Family, Authority, EXTRA> {
        let Session { id, stream, writer } = session;
        let selected = match self.check_scope(id, progress.host(), progress.target()) {
            Ok(scope) => scope,
            Err(cause) => return Run::Done(Resolution::Authority(cause)),
        };
        let point = match self.point(stream, offer.key).await {
            Ok(point) => point,
            Err(result) => return Run::Done(result),
        };
        if let Err(run) = Self::check_point(writer.as_mut(), &point, retry.as_ref()) {
            return run;
        }
        let mut fresh = match self.classify(stream, offer, point, progress) {
            Ok(fresh) => fresh,
            Err(result) => return Run::Done(result),
        };
        let Some(retry) = retry else {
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
        let limit = match retry {
            Retry::Once => 1,
            Retry::OnConflict(limit) => limit.get(),
        };
        for attempts in 1..=limit {
            if let Err(run) = self.load(writer, id, stream, &fresh, &progress.scans).await {
                return run;
            }
            let execution = Execution {
                offer,
                stream,
                revision: fresh.revision,
                attempts,
            };
            match self.attempt(writer, execution, progress).await {
                Attempt::End(run) => return run,
                Attempt::Conflict { actual, .. } => {
                    if attempts == limit || actual.is_none() {
                        return Run::Settled;
                    }
                    // Until this point disposal can still interrupt the finished attempt.
                    // The next attempt starts without an outstanding submission.
                    progress.confirmed_no_effect();
                    fresh = match self.refresh(stream, offer, writer, progress).await {
                        Ok(fresh) => fresh,
                        Err(run) => return run,
                    };
                }
            }
        }
        unreachable!("a positive retry limit always executes or returns")
    }

    fn check_writer(
        writer: &mut Writer<Family, EXTRA>,
        current: Option<HostingEpoch>,
        head: Option<Version>,
    ) -> Result<(), RunOf<Backend, Family, Authority, EXTRA>> {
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

    fn check_point(
        writer: Option<&mut Writer<Family, EXTRA>>,
        point: &Point<Backend::AllPosition>,
        retry: Option<&Retry>,
    ) -> Result<(), RunOf<Backend, Family, Authority, EXTRA>> {
        if let Some(writer) = writer {
            if retry.is_some() {
                Self::check_writer(writer, point.epoch, point.head)?;
            }
            Self::check_revision(writer, point).map_err(Run::Done)?;
        }
        Ok(())
    }

    fn check_epoch(
        offered: HostingEpoch,
        current: Option<HostingEpoch>,
    ) -> Result<(), RunOf<Backend, Family, Authority, EXTRA>> {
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
        writer: &mut Writer<Family, EXTRA>,
        point: &Point<Backend::AllPosition>,
    ) -> Result<(), ResolutionOf<Backend, Family, Authority, EXTRA>> {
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
        writer: &mut Writer<Family, EXTRA>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> Result<Fresh, RunOf<Backend, Family, Authority, EXTRA>> {
        let point = self.point(stream, offer.key).await.map_err(Run::Done)?;
        Self::check_writer(writer, point.epoch, point.head)?;
        Self::check_revision(writer, &point).map_err(Run::Done)?;
        self.classify(stream, offer, point, progress)
            .map_err(Run::Done)
    }

    async fn load(
        &self,
        writer: &mut Writer<Family, EXTRA>,
        id: &EntityId<IdOf<Family, EXTRA>>,
        stream: &StreamKey,
        fresh: &Fresh,
        scans: &Scans,
    ) -> Result<(), RunOf<Backend, Family, Authority, EXTRA>> {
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
            &self.family.model,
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
        writer: &mut Writer<Family, EXTRA>,
        execution: Execution<'_, '_>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> AttemptOf<Backend, Family, Authority, EXTRA> {
        let Execution {
            offer,
            stream,
            revision,
            ..
        } = execution;
        let Cache::Ready(root) = &mut writer.cache else {
            unreachable!("attempt requires the verified root");
        };
        let prepared =
            match command::prepare(root, &self.family.model, offer.command, self.receipts) {
                Ok(prepared) => prepared,
                Err(cause) => return Attempt::End(Run::Done(Resolution::Prepare(cause))),
            };
        if let Err(run) = self.admit(&mut writer.claim).await {
            return Attempt::End(run);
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
        match result {
            Submission::Committed(receipt) => {
                let confirmed = prepared.confirm(receipt);
                let receipt_check = confirmed.cache.as_ref().map(drop).map_err(|cause| *cause);
                let version = confirmed.answer.receipt.version;
                progress.settle(Outcome {
                    offer: offer.command.clone(),
                    stream: stream.clone(),
                    result: Resolution::Committed {
                        answer: confirmed.answer,
                        receipt_check,
                    },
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
                Attempt::End(Run::Settled)
            }
            other => {
                let discarded = prepared.discard();
                let replacement = match &other {
                    Submission::StaleAuthority { .. } | Submission::StalePolicy(_) => None,
                    _ => Some(Cache::Reload),
                };
                let attempt = self.refused(writer, execution, expected, other, progress);
                let settled = Self::settle_refusal(execution, attempt, progress);
                if let Some(replacement) = replacement {
                    writer.cache = replacement;
                } else {
                    writer.discard_behind_floor();
                }
                drop(discarded);
                settled
            }
        }
    }

    fn settle_refusal(
        execution: Execution<'_, '_>,
        attempt: AttemptOf<Backend, Family, Authority, EXTRA>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> AttemptOf<Backend, Family, Authority, EXTRA> {
        let (result, next) = match attempt {
            Attempt::End(Run::Done(result)) => (result, Attempt::End(Run::Settled)),
            Attempt::End(Run::Drain(result)) => (result, Attempt::End(Run::SettledDrain)),
            Attempt::Conflict { expected, actual } => (
                Resolution::Conflict {
                    expected,
                    actual,
                    attempts: execution.attempts,
                },
                Attempt::Conflict { expected, actual },
            ),
            settled @ Attempt::End(Run::Settled | Run::SettledDrain) => return settled,
        };
        progress.settle(Outcome {
            offer: execution.offer.command.clone(),
            stream: execution.stream.clone(),
            result,
        });
        next
    }

    fn refused(
        &self,
        writer: &mut Writer<Family, EXTRA>,
        execution: Execution<'_, '_>,
        expected: Option<Version>,
        submission: Submission<Backend::AllPosition, Backend::Error>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> AttemptOf<Backend, Family, Authority, EXTRA> {
        let Execution {
            offer,
            stream,
            revision,
            ..
        } = execution;
        let result = match submission {
            Submission::Conflict { actual } => {
                writer.floor = writer.floor.max(actual);
                return Attempt::Conflict { expected, actual };
            }
            Submission::StaleAuthority { current } => {
                let offered = writer.claim.epoch();
                let run = Self::check_epoch(offered, current).expect_err("native epoch differs");
                return Attempt::End(run);
            }
            Submission::Regressed { actual } => Resolution::Regressed {
                floor: expected,
                actual,
            },
            Submission::Invalid(cause) => {
                return Attempt::End(Run::Drain(Resolution::Inbox(cause)));
            }
            Submission::Uncertain(cause) => Resolution::Uncertain(cause),
            Submission::StalePolicy(point) => {
                if let Err(run) = Self::check_writer(writer, point.epoch, point.head) {
                    return Attempt::End(run);
                }
                if let Err(result) = Self::check_revision(writer, &point) {
                    return Attempt::End(Run::Done(result));
                }
                match self.classify(stream, offer, point, progress) {
                    Err(result) => result,
                    Ok(fresh) => Resolution::PolicyChanged {
                        expected: revision,
                        current: fresh.revision,
                    },
                }
            }
            Submission::Replayed(record) => self.replayed(
                stream,
                offer.command,
                CommandLookup::Recorded(record),
                progress,
            ),
            Submission::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            Submission::Committed(_) => unreachable!("confirmation consumes the prepared command"),
        };
        Attempt::End(Run::Done(result))
    }

    fn replayed(
        &self,
        stream: &StreamKey,
        command: &CommandOffer,
        lookup: CommandLookup<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, Family, Authority, EXTRA>,
    ) -> ResolutionOf<Backend, Family, Authority, EXTRA> {
        match record::classify(command, lookup) {
            RecordedLookup::Matching(record) => {
                self.decode_record(stream, command, record, progress)
            }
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
