//! Conformance aggregate, v1->v2 upcasting codec, failing snapshot store,
//! deterministic placement authority, and internal commit-fault wrapper.

use core::convert::Infallible;
use core::error::Error;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64};
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures_util::Stream;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::envelope::EnvelopeError;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::upcasting::EventMorsel;
use mnesis_store::{
    AppendError, Decode, Encode, JsonCodec, PendingBatch, PersistedEnvelope, RawEventStore,
    SchemaVersion, Store, StreamKey, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::durable::placement::{
    Affinity, Assignment, AssignmentRequest, Assignments, AuthorityTime, AuthorityView, Candidacy,
    Candidate, Durability, FamilyPolicy, Holder, Ownership, PlacementClaim, PlacementMode,
    PlacementPolicy, PlacementRead, PlacementReadError, PlacementRequest, PlacementRow,
    PlacementScope, ReplicationMode, Resources, SourceFreeze,
};
use crate::durable::{HostingEpoch, SharedError};
use crate::ports::identity::{
    DeploymentId, PrincipalAid, ProtocolName, RuntimeSessionId, ScopedActorId, TenantId,
};

use super::DurableConformanceFailure;

// =============================================================================
// Conformance Aggregate (LedgerAccount) & Legacy v1 Aggregate (LegacyAccount)
// =============================================================================

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LedgerEvent {
    Credited(u64),
    Debited(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AccountState {
    pub(super) balance: u64,
    pub(super) applied: u64,
}

impl AggregateState for AccountState {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self {
            balance: 0,
            applied: 0,
        }
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        match event {
            LedgerEvent::Credited(amount) => Self {
                balance: self.balance.saturating_add(*amount),
                applied: self.applied.saturating_add(1),
            },
            LedgerEvent::Debited(amount) => Self {
                balance: self.balance.saturating_sub(*amount),
                applied: self.applied.saturating_add(1),
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("insufficient balance {balance} for debit {requested}")]
pub(super) struct InsufficientBalance {
    pub(super) balance: u64,
    pub(super) requested: u64,
}

#[mnesis::aggregate(state = AccountState, error = InsufficientBalance, id = String)]
pub(super) struct LedgerAccount;

pub(super) struct Credit(pub(super) u64);

pub(super) struct DoubleCredit {
    pub(super) first: u64,
    pub(super) second: u64,
}

pub(super) struct Debit(pub(super) u64);

pub(super) struct NoOpCommand;

impl Handle<Credit> for LedgerAccount {
    fn handle(
        _: &AccountState,
        Credit(amount): Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<DoubleCredit, 1> for LedgerAccount {
    fn handle(
        _: &AccountState,
        command: DoubleCredit,
    ) -> Result<Option<Events<LedgerEvent, 1>>, InsufficientBalance> {
        let mut events = Events::<LedgerEvent, 1>::new(LedgerEvent::Credited(command.first));
        events.add(LedgerEvent::Credited(command.second));
        Ok(Some(events))
    }
}

impl Handle<Debit> for LedgerAccount {
    fn handle(
        state: &AccountState,
        Debit(requested): Debit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        if requested > state.balance {
            return Err(InsufficientBalance {
                balance: state.balance,
                requested,
            });
        }
        Ok(Some(Events::new(LedgerEvent::Debited(requested))))
    }
}

impl Handle<NoOpCommand> for LedgerAccount {
    fn handle(
        _: &AccountState,
        NoOpCommand: NoOpCommand,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(None)
    }
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
pub(super) enum LegacyEvent {
    LegacyCredit(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LegacyState {
    pub(super) balance: u64,
}

impl AggregateState for LegacyState {
    type Event = LegacyEvent;

    fn initial() -> Self {
        Self { balance: 0 }
    }

    fn apply(self, event: &LegacyEvent) -> Self {
        match event {
            LegacyEvent::LegacyCredit(amount) => Self {
                balance: self.balance.saturating_add(*amount),
            },
        }
    }
}

#[mnesis::aggregate(state = LegacyState, error = Infallible, id = String)]
pub(super) struct LegacyAccount;

pub(super) struct LegacyDeposit(pub(super) u64);

impl Handle<LegacyDeposit> for LegacyAccount {
    fn handle(
        _: &LegacyState,
        LegacyDeposit(amount): LegacyDeposit,
    ) -> Result<Option<Events<LegacyEvent>>, Infallible> {
        Ok(Some(Events::new(LegacyEvent::LegacyCredit(amount))))
    }
}

// =============================================================================
// Deterministic v1 -> v2 EventMorsel Upcast Codec (DUR-10)
// =============================================================================

#[derive(Default)]
pub(super) struct V2UpcastCodec {
    json: JsonCodec,
}

impl Encode<LedgerEvent> for V2UpcastCodec {
    type Error = <JsonCodec as Encode<LedgerEvent>>::Error;

    fn encode(&self, event: &LedgerEvent) -> Result<Bytes, Self::Error> {
        self.json.encode(event)
    }
}

fn upcast_ledger_morsel(morsel: EventMorsel<'_>) -> Result<EventMorsel<'_>, serde_json::Error> {
    if morsel.event_type() == "LegacyCredit" {
        let LegacyEvent::LegacyCredit(amount) = serde_json::from_slice(morsel.payload())?;
        let upgraded = serde_json::to_vec(&LedgerEvent::Credited(amount))?;
        return Ok(EventMorsel::new(
            "Credited",
            SchemaVersion::INITIAL,
            upgraded,
        ));
    }
    Ok(morsel)
}

impl Decode<LedgerEvent> for V2UpcastCodec {
    type Output<'event> = LedgerEvent;
    type Error = serde_json::Error;

    fn decode<'event>(
        &'event self,
        event: &'event PersistedEnvelope,
    ) -> Result<Self::Output<'event>, Self::Error> {
        let morsel = EventMorsel::borrowed(
            event.event_type(),
            event.schema_version_value(),
            event.payload(),
        );
        let upgraded = upcast_ledger_morsel(morsel)?;
        serde_json::from_slice(upgraded.payload())
    }
}

// =============================================================================
// Failing SnapshotStore (DUR-17)
// =============================================================================

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum SnapshotFault {
    FailBoth,
    StaleHydrate,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SnapshotFailure {
    #[error("injected snapshot commit failure")]
    CommitUnavailable,
    #[error("injected snapshot hydrate failure")]
    HydrateUnavailable,
}

pub(super) struct FailingSnapshotStore {
    mode: Mutex<SnapshotFault>,
}

impl FailingSnapshotStore {
    pub(super) const fn new(mode: SnapshotFault) -> Self {
        Self {
            mode: Mutex::new(mode),
        }
    }

    pub(super) fn set_mode(&self, mode: SnapshotFault) {
        *self.mode.lock() = mode;
    }
}

impl SnapshotStore<AccountState, Version> for FailingSnapshotStore {
    type Error = SnapshotFailure;

    fn hydrate(
        &self,
        _id: &impl Id,
        _schema_version: NonZeroU32,
    ) -> impl Future<Output = Result<Hydrated<AccountState, Version>, Self::Error>> + Send {
        let mode = *self.mode.lock();
        ready(match mode {
            SnapshotFault::FailBoth => Err(SnapshotFailure::HydrateUnavailable),
            SnapshotFault::StaleHydrate => Ok(Hydrated::Stale {
                stored_schema: NonZeroU32::MIN,
            }),
        })
    }

    fn commit(
        &self,
        _id: &impl Id,
        _schema_version: NonZeroU32,
        _position: Version,
        _state: &AccountState,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Err(SnapshotFailure::CommitUnavailable))
    }
}

// =============================================================================
// Deterministic In-Process Placement Authority (PLACE-07)
// =============================================================================

#[derive(Debug, thiserror::Error)]
pub(super) enum PlacementAuthorityError {
    #[error("placement request targets an unexpected entity or scope")]
    ScopeMismatch,
    #[error("another placement reservation is already pending")]
    ReservationPending,
    #[error("source holder is frozen for a different successor")]
    FrozenForOtherSuccessor,
    #[error("placement candidacy refused: {0}")]
    CandidacyRefused(String),
    #[error(
        "confirmation does not match the saved reservation (expected {expected:?}, offered {offered:?})"
    )]
    ConfirmationMismatch {
        expected: Option<HostingEpoch>,
        offered: HostingEpoch,
    },
    #[error("placement read construction failed: {0:?}")]
    ReadConstruction(PlacementReadError),
}

#[derive(Clone)]
enum AuthorityGate {
    Open,
    Frozen { successor: Holder },
}

#[derive(Clone)]
struct StaleObserveOverride {
    holder: Holder,
    row_scope: PlacementScope,
    row_ownership: Ownership,
    row_now: AuthorityTime,
    source_claim: PlacementClaim,
}

struct PlacementAuthorityState {
    entity_id: String,
    protocol: ProtocolName,
    row: PlacementRow,
    pending: Option<Assignment>,
    gate: AuthorityGate,
    stale_override: Option<StaleObserveOverride>,
}

#[derive(Clone)]
pub(super) struct ConformancePlacementAuthority {
    state: Arc<Mutex<PlacementAuthorityState>>,
}

impl ConformancePlacementAuthority {
    pub(super) fn new(entity_id: String, scope: PlacementScope, protocol: ProtocolName) -> Self {
        Self {
            state: Arc::new(Mutex::new(PlacementAuthorityState {
                entity_id,
                protocol,
                row: PlacementRow {
                    scope,
                    ownership: Ownership::Unassigned,
                    now: AuthorityTime(1),
                },
                pending: None,
                gate: AuthorityGate::Open,
                stale_override: None,
            })),
        }
    }

    pub(super) fn freeze_for(&self, successor: Holder) {
        self.state.lock().gate = AuthorityGate::Frozen { successor };
    }

    pub(super) fn capture_stale_observation_for(&self, holder: Holder) -> Option<StaleSnapshot> {
        let state = self.state.lock();
        let Ownership::Held(lease) = &state.row.ownership else {
            return None;
        };
        if lease.holder() != &holder {
            return None;
        }
        let claim = PlacementClaim {
            scope: state.row.scope.clone(),
            holder: holder.clone(),
            epoch: lease.epoch(),
        };
        Some(StaleSnapshot {
            holder,
            row_scope: state.row.scope.clone(),
            row_ownership: state.row.ownership.clone(),
            row_now: state.row.now,
            source_claim: claim,
        })
    }

    pub(super) fn install_stale_observation(&self, snapshot: StaleSnapshot) {
        self.state.lock().stale_override = Some(StaleObserveOverride {
            holder: snapshot.holder,
            row_scope: snapshot.row_scope,
            row_ownership: snapshot.row_ownership,
            row_now: snapshot.row_now,
            source_claim: snapshot.source_claim,
        });
    }

    fn reserve_sync(
        &self,
        request: &AssignmentRequest<'_, String>,
    ) -> Result<Assignment, PlacementAuthorityError> {
        let mut state = self.state.lock();
        if state.entity_id != *request.id
            || &state.row.scope != request.scope
            || &state.protocol != request.family
        {
            return Err(PlacementAuthorityError::ScopeMismatch);
        }
        if state.pending.is_some() {
            return Err(PlacementAuthorityError::ReservationPending);
        }
        if let AuthorityGate::Frozen { successor } = &state.gate
            && successor != request.holder
        {
            return Err(PlacementAuthorityError::FrozenForOtherSuccessor);
        }
        let protocols = BTreeSet::from([state.protocol.clone()]);
        let resources = Resources {
            cpu_millis: 1,
            memory_bytes: 1,
        };
        let family = FamilyPolicy {
            protocol: state.protocol.clone(),
            durability: Durability::Durable,
            resources,
            lease_term: const { NonZeroU64::MIN.saturating_add(9) },
            replication: ReplicationMode::SingleWriter,
        };
        let policy = PlacementPolicy {
            mode: PlacementMode::Automatic,
            family: &family,
            affinity: Affinity::default(),
        };
        let occupants = BTreeMap::new();
        let candidacy = Candidacy {
            policy: &policy,
            candidate: Candidate {
                holder: request.holder,
                protocols: &protocols,
                durability: Durability::Durable,
                available: resources,
                occupants: &occupants,
            },
        };
        let view = AuthorityView::Current {
            scope: &state.row.scope,
            ownership: &state.row.ownership,
            now: state.row.now,
        };
        let prior = match &state.row.ownership {
            Ownership::Unassigned => None,
            Ownership::Vacant(epoch) => Some(*epoch),
            Ownership::Held(lease) => Some(lease.epoch()),
        };
        let predecessor;
        let placement_request = match view.grant() {
            Ok(grant) => {
                predecessor = grant.into_claim();
                PlacementRequest::Supersede {
                    expected: &predecessor,
                    replacement: candidacy,
                }
            }
            Err(_) => PlacementRequest::Acquire(candidacy),
        };
        let assignment = Assignment::new(&view, placement_request, prior)
            .map_err(|cause| PlacementAuthorityError::CandidacyRefused(format!("{cause:?}")))?;
        state.pending = Some(assignment.clone());
        Ok(assignment)
    }

    fn observe_sync(
        &self,
        claim: &PlacementClaim,
    ) -> Result<PlacementRead, PlacementAuthorityError> {
        let state = self.state.lock();
        if let Some(stale) = &state.stale_override
            && stale.holder == claim.holder
        {
            let row = PlacementRow {
                scope: stale.row_scope.clone(),
                ownership: stale.row_ownership.clone(),
                now: stale.row_now,
            };
            return PlacementRead::open(row, stale.source_claim.clone())
                .map_err(PlacementAuthorityError::ReadConstruction);
        }
        let row = PlacementRow {
            scope: state.row.scope.clone(),
            ownership: state.row.ownership.clone(),
            now: state.row.now,
        };
        match &state.gate {
            AuthorityGate::Open => PlacementRead::open(row, claim.clone())
                .map_err(PlacementAuthorityError::ReadConstruction),
            AuthorityGate::Frozen { successor } => {
                let freeze = SourceFreeze::new(NonZeroU64::MIN, claim.clone(), successor.clone())
                    .map_err(PlacementAuthorityError::ReadConstruction)?;
                PlacementRead::frozen(row, freeze)
                    .map_err(PlacementAuthorityError::ReadConstruction)
            }
        }
    }

    fn confirm_sync(
        &self,
        assignment: &Assignment,
        epoch: HostingEpoch,
    ) -> Result<PlacementClaim, PlacementAuthorityError> {
        let mut state = self.state.lock();
        let saved =
            state
                .pending
                .as_ref()
                .ok_or(PlacementAuthorityError::ConfirmationMismatch {
                    expected: None,
                    offered: epoch,
                })?;
        if saved.target() != assignment.target() || saved.prior() != assignment.prior() {
            return Err(PlacementAuthorityError::ConfirmationMismatch {
                expected: Some(saved.target().epoch),
                offered: epoch,
            });
        }
        let confirmed = saved.clone().confirm(epoch).map_err(|reserved| {
            PlacementAuthorityError::ConfirmationMismatch {
                expected: Some(reserved.target().epoch),
                offered: epoch,
            }
        })?;
        state.row.ownership = confirmed.ownership;
        state.pending = None;
        if matches!(&state.gate, AuthorityGate::Frozen { successor } if successor == &confirmed.claim.holder)
        {
            state.gate = AuthorityGate::Open;
        }
        Ok(confirmed.claim)
    }
}

pub(super) struct StaleSnapshot {
    holder: Holder,
    row_scope: PlacementScope,
    row_ownership: Ownership,
    row_now: AuthorityTime,
    source_claim: PlacementClaim,
}

impl Assignments<String> for ConformancePlacementAuthority {
    type Error = PlacementAuthorityError;

    fn placement(&self, id: &String) -> Result<Option<ScopedActorId>, Self::Error> {
        let state = self.state.lock();
        if state.entity_id != *id {
            return Err(PlacementAuthorityError::ScopeMismatch);
        }
        Ok(Some(state.row.scope.actor.clone()))
    }

    fn reserve(
        &self,
        request: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        ready(self.reserve_sync(&request))
    }

    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        ready(self.observe_sync(claim))
    }

    fn confirm(
        &self,
        assignment: Assignment,
        epoch: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        ready(self.confirm_sync(&assignment, epoch))
    }
}

pub(super) fn conformance_namespace() -> Result<crate::durable::Namespace, String> {
    let deployment = DeploymentId::try_from(Box::<str>::from("conformance"))
        .map_err(|err| format!("invalid conformance deployment id: {err:?}"))?;
    let tenant = TenantId::try_from(Box::<str>::from("durable"))
        .map_err(|err| format!("invalid conformance tenant id: {err:?}"))?;
    let family = ProtocolName::try_from(Box::<str>::from("ledger"))
        .map_err(|err| format!("invalid conformance family name: {err:?}"))?;
    let controller = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .map_err(|err| format!("invalid conformance controller AID: {err}"))?;
    Ok(crate::durable::Namespace::new(
        deployment, tenant, family, controller,
    ))
}

pub(super) fn conformance_holder(runtime_label: &str) -> Result<Holder, String> {
    let node = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .map_err(|err| format!("invalid conformance node AID: {err}"))?;
    let runtime = RuntimeSessionId::try_from(Box::<str>::from(runtime_label))
        .map_err(|err| format!("invalid conformance runtime session id: {err:?}"))?;
    Ok(Holder { node, runtime })
}

// =============================================================================
// Internal CommitFaultStore (DUR-07 & DUR-18)
// =============================================================================

#[derive(Debug, thiserror::Error)]
pub(super) enum CommitFaultError {
    #[error("inner store failed: {0}")]
    Inner(#[source] SharedError),
    #[error("injected uncertain store failure")]
    InjectedUncertainty,
    #[error("fault store failed to encode external event")]
    Encode(#[source] serde_json::Error),
    #[error("fault store failed to build envelope")]
    Envelope(#[source] EnvelopeError),
    #[error("internal fault store setup error: {0}")]
    Internal(String),
    #[error("unexpected append error from inner store: {0}")]
    OtherAppend(String),
}

pub(super) fn extract_commit_fault_error<SetupError, StoreError>(
    cause: SharedError,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match cause.downcast_ref::<CommitFaultError>() {
        Some(CommitFaultError::InjectedUncertainty) => {
            DurableConformanceFailure::InvariantViolated {
                detail: String::from(
                    "unexpected injected uncertainty surfaced outside fault probe",
                ),
            }
        }
        Some(CommitFaultError::Encode(err)) => DurableConformanceFailure::InvariantViolated {
            detail: format!("internal commit fault event encoding failed: {err}"),
        },
        Some(CommitFaultError::Envelope(err)) => DurableConformanceFailure::InvariantViolated {
            detail: format!("internal commit fault envelope encoding failed: {err}"),
        },
        Some(CommitFaultError::Internal(detail) | CommitFaultError::OtherAppend(detail)) => {
            DurableConformanceFailure::InvariantViolated {
                detail: detail.clone(),
            }
        }
        Some(CommitFaultError::Inner(inner)) => {
            DurableConformanceFailure::EntityStore(inner.clone())
        }
        None => DurableConformanceFailure::EntityStore(cause),
    }
}

#[derive(Clone, Debug)]
pub(super) enum CommitFaultMode {
    PassThrough,
    CommitThenFail,
    FailBeforeCommit,
    InjectExternalConflict { amount: u64 },
    LagPolicyHead { lagged_head: Option<Version> },
    ReturnCommitHeadRegressed { actual: Option<Version> },
}

#[derive(Clone)]
pub(super) struct CommitFaultController {
    mode: Arc<Mutex<CommitFaultMode>>,
}

impl CommitFaultController {
    pub(super) fn arm(&self, mode: CommitFaultMode) {
        *self.mode.lock() = mode;
    }

    pub(super) fn disarm(&self) {
        *self.mode.lock() = CommitFaultMode::PassThrough;
    }

    fn current(&self) -> CommitFaultMode {
        self.mode.lock().clone()
    }
}

pub(super) struct CommitFaultEventStream<Inner> {
    inner: Pin<Box<Inner>>,
}

impl<Inner, StoreError> Stream for CommitFaultEventStream<Inner>
where
    Inner: Stream<Item = Result<PersistedEnvelope, StoreError>> + Send + 'static,
    StoreError: Error + Send + Sync + 'static,
{
    type Item = Result<PersistedEnvelope, CommitFaultError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx).map(|opt| {
            opt.map(|res| res.map_err(|err| CommitFaultError::Inner(SharedError::new(err))))
        })
    }
}

pub(super) struct CommitFaultAllStream<Inner> {
    inner: Pin<Box<Inner>>,
}

impl<Inner, Position, StoreError> Stream for CommitFaultAllStream<Inner>
where
    Inner: Stream<Item = Result<(Position, StreamKey, PersistedEnvelope), StoreError>>
        + Send
        + 'static,
    StoreError: Error + Send + Sync + 'static,
{
    type Item = Result<(Position, StreamKey, PersistedEnvelope), CommitFaultError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx).map(|opt| {
            opt.map(|res| res.map_err(|err| CommitFaultError::Inner(SharedError::new(err))))
        })
    }
}

pub(super) struct CommitFaultStore<Backend> {
    inner: Store<Backend>,
    controller: CommitFaultController,
}

impl<Backend> CommitFaultStore<Backend> {
    pub(super) fn new(inner: Store<Backend>) -> Self {
        let controller = CommitFaultController {
            mode: Arc::new(Mutex::new(CommitFaultMode::PassThrough)),
        };
        Self { inner, controller }
    }

    pub(super) fn controller(&self) -> CommitFaultController {
        self.controller.clone()
    }
}

fn map_append_error<StoreError>(err: AppendError<StoreError>) -> AppendError<CommitFaultError>
where
    StoreError: Error + Send + Sync + 'static,
{
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::Store(cause) => {
            AppendError::Store(CommitFaultError::Inner(SharedError::new(cause)))
        }
        other => AppendError::Store(CommitFaultError::OtherAppend(format!("{other}"))),
    }
}

impl<Backend: RawEventStore + 'static> RawEventStore for CommitFaultStore<Backend> {
    type Error = CommitFaultError;
    type Stream = CommitFaultEventStream<Backend::Stream>;
    type AllPosition = Backend::AllPosition;
    type AllStream = CommitFaultAllStream<Backend::AllStream>;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner
            .raw()
            .append(id, expected_version, batch)
            .await
            .map_err(map_append_error)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let stream = self
            .inner
            .raw()
            .read_stream(id, from)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))?;
        Ok(CommitFaultEventStream {
            inner: Box::pin(stream),
        })
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let stream = self
            .inner
            .raw()
            .read_all(from)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))?;
        Ok(CommitFaultAllStream {
            inner: Box::pin(stream),
        })
    }
}

impl<Backend: CommandInbox + 'static> CommandInbox for CommitFaultStore<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, Self::Error> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, Self::Error> {
        self.inner
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(map_append_error)
    }
}

impl<Backend: PolicyInbox + 'static> PolicyInbox for CommitFaultStore<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, Self::Error> {
        let mut read = self
            .inner
            .raw()
            .read_policy(stream, key)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))?;
        if let CommitFaultMode::LagPolicyHead { lagged_head } = self.controller.current() {
            read.head = lagged_head;
        }
        Ok(read)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, Self::Error> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(|err| CommitFaultError::Inner(SharedError::new(err)))
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        match self.controller.current() {
            CommitFaultMode::PassThrough | CommitFaultMode::LagPolicyHead { .. } => self
                .inner
                .raw()
                .commit_guarded(stream, expected_policy, write)
                .await
                .map_err(map_append_error),
            CommitFaultMode::FailBeforeCommit => {
                Err(AppendError::Store(CommitFaultError::InjectedUncertainty))
            }
            CommitFaultMode::CommitThenFail => {
                let committed = self
                    .inner
                    .raw()
                    .commit_guarded(stream, expected_policy, write)
                    .await
                    .map_err(map_append_error)?;
                drop(committed);
                Err(AppendError::Store(CommitFaultError::InjectedUncertainty))
            }
            CommitFaultMode::InjectExternalConflict { amount } => {
                let next_version = match write.expected {
                    Some(prev) => prev.next().ok_or_else(|| {
                        AppendError::Store(CommitFaultError::Internal(String::from(
                            "external conflict probe version overflowed",
                        )))
                    })?,
                    None => Version::INITIAL,
                };
                let encoded = JsonCodec::default()
                    .encode(&LedgerEvent::Credited(amount))
                    .map_err(|err| AppendError::Store(CommitFaultError::Encode(err)))?;
                let external_env = pending_envelope(next_version)
                    .event_type("Credited")
                    .payload(encoded)
                    .schema_version(SchemaVersion::INITIAL)
                    .build()
                    .map_err(|err| AppendError::Store(CommitFaultError::Envelope(err)))?;
                let batch =
                    PendingBatch::new(core::slice::from_ref(&external_env)).ok_or_else(|| {
                        AppendError::Store(CommitFaultError::Internal(String::from(
                            "external conflict probe single-envelope batch was empty",
                        )))
                    })?;
                let _ = self
                    .inner
                    .raw()
                    .append(stream, write.expected, batch)
                    .await
                    .map_err(map_append_error)?;
                self.inner
                    .raw()
                    .commit_guarded(stream, expected_policy, write)
                    .await
                    .map_err(map_append_error)
            }
            CommitFaultMode::ReturnCommitHeadRegressed { actual } => {
                Ok(GuardedCommit::HeadRegressed { actual })
            }
        }
    }
}
