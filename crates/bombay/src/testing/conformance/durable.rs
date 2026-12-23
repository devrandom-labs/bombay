//! Portable durable storage and runtime conformance suite for Bombay's native
//! `mnesis` + `mnesis-store` (`PolicyInbox`) integration.
//!
//! Downstream storage adapters (`mnesis-inmemory`, `mnesis-fjall`, SQL backends,
//! or custom `PolicyInbox` implementations) implement [`DurableFixture`] and
//! [`DurableInstance`] and verify all twelve durable runtime laws with
//! [`run_durable_conformance`] or individual laws with [`run_durable_law`].
//!
//! ```
//! # use std::convert::Infallible;
//! # use bombay::testing::conformance::durable::{
//! #     DurableFixture, DurableInstance, DurableLaw, SharedPolicyInbox,
//! #     run_durable_conformance,
//! # };
//! # use bombay_durable_drivers::memory::InMemoryStore;
//! struct MemoryInstance {
//!     store: SharedPolicyInbox<InMemoryStore>,
//! }
//!
//! impl DurableInstance for MemoryInstance {
//!     type Backend = SharedPolicyInbox<InMemoryStore>;
//!     type Error = Infallible;
//!
//!     async fn open(&self) -> Result<Self::Backend, Self::Error> {
//!         Ok(self.store.clone())
//!     }
//! }
//!
//! struct MemoryFixture;
//!
//! impl DurableFixture for MemoryFixture {
//!     type Instance = MemoryInstance;
//!     type Error = Infallible;
//!
//!     async fn instance(&self) -> Result<Self::Instance, Self::Error> {
//!         Ok(MemoryInstance {
//!             store: SharedPolicyInbox::new(InMemoryStore::new()),
//!         })
//!     }
//! }
//!
//! # let runtime = tokio::runtime::Builder::new_current_thread()
//! #     .enable_all()
//! #     .build()
//! #     .expect("tokio runtime");
//! # runtime.block_on(async {
//! let report = run_durable_conformance(&MemoryFixture)
//!     .await
//!     .expect("in-memory store satisfies every durable law");
//! assert_eq!(report.verified(), &DurableLaw::ALL);
//! # });
//! ```

mod faults;
mod laws_core;
mod laws_effects;
mod laws_fencing;
mod model;

pub use faults::{
    FaultMode, FaultyAllStream, FaultyDurableFixture, FaultyDurableInstance, FaultyEventStream,
    FaultyPolicyInbox, FaultyStoreError,
};

use core::error::Error;
use core::fmt;
use core::future::Future;
use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis::Version;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey};

use crate::application::{App, RunningApp};
use crate::durable::{
    AdvanceError, AuthorityError, ConfiguredStore, EntityError, EventCodec, Hosted, IssueError,
    MnesisOutboxError, MnesisRemindersError, Resolution, StoreConfig, TransferError, Uncertainty,
};
use crate::{ShutdownError, StartupError};

use model::{CommitFaultController, CommitFaultStore, LedgerAccount, extract_commit_fault_error};

/// The twelve durable storage and runtime laws verified by the portable conformance suite.
#[must_use]
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum DurableLaw {
    /// Atomic batch persistence and receipt/event consistency (`DUR-05`).
    Dur05AtomicBatch,
    /// Conflict handling, uncertain commits, and payload fingerprint enforcement (`DUR-07`).
    Dur07ConflictAndUncertainty,
    /// Crash and fsync durability across full store close and reopen (`DUR-09`).
    Dur09CrashReopenRecovery,
    /// Deterministic schema upcasting and incompatible-event quarantine (`DUR-10`).
    Dur10SchemaUpcastAndQuarantine,
    /// Storage-level monotonic `HostingEpoch` writer fencing (`DUR-13`).
    Dur13StaleEpochFencing,
    /// Survival across best-effort snapshot, wake, and cache failures (`DUR-17`).
    Dur17SnapshotAndWakeSurvival,
    /// Post-commit read-your-writes and stale-read regression refusal (`DUR-18`).
    Dur18PostCommitReadYourWrites,
    /// Atomic outbox intent persistence with the originating command (`OUT-01`).
    Out01AtomicOutboxIntents,
    /// Crash-safe epoch-fenced outbox checkpoints (`OUT-04`).
    Out04CrashSafeOutboxCheckpoints,
    /// Transactional recipient outbox deduplication (`OUT-05`).
    Out05RecipientOutboxDeduplication,
    /// Atomic reminder upsert and cancel persistence (`REM-02`).
    Rem02AtomicReminderMutations,
    /// Placement-authority supersession and assigned-mode epoch fencing (`PLACE-07`).
    Place07AssignedEpochFencing,
}

impl DurableLaw {
    /// All twelve durable laws in canonical execution order.
    pub const ALL: [Self; 12] = [
        Self::Dur05AtomicBatch,
        Self::Dur07ConflictAndUncertainty,
        Self::Dur09CrashReopenRecovery,
        Self::Dur10SchemaUpcastAndQuarantine,
        Self::Dur13StaleEpochFencing,
        Self::Dur17SnapshotAndWakeSurvival,
        Self::Dur18PostCommitReadYourWrites,
        Self::Out01AtomicOutboxIntents,
        Self::Out04CrashSafeOutboxCheckpoints,
        Self::Out05RecipientOutboxDeduplication,
        Self::Rem02AtomicReminderMutations,
        Self::Place07AssignedEpochFencing,
    ];

    /// Stable law identifier (e.g. `"DUR-05"`, `"OUT-01"`, `"REM-02"`, `"PLACE-07"`).
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::Dur05AtomicBatch => "DUR-05",
            Self::Dur07ConflictAndUncertainty => "DUR-07",
            Self::Dur09CrashReopenRecovery => "DUR-09",
            Self::Dur10SchemaUpcastAndQuarantine => "DUR-10",
            Self::Dur13StaleEpochFencing => "DUR-13",
            Self::Dur17SnapshotAndWakeSurvival => "DUR-17",
            Self::Dur18PostCommitReadYourWrites => "DUR-18",
            Self::Out01AtomicOutboxIntents => "OUT-01",
            Self::Out04CrashSafeOutboxCheckpoints => "OUT-04",
            Self::Out05RecipientOutboxDeduplication => "OUT-05",
            Self::Rem02AtomicReminderMutations => "REM-02",
            Self::Place07AssignedEpochFencing => "PLACE-07",
        }
    }
}

impl fmt::Display for DurableLaw {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.code())
    }
}

/// Summary returned when a fixture satisfies every durable conformance law.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DurableConformanceReport {
    verified: Vec<DurableLaw>,
}

impl DurableConformanceReport {
    /// Laws verified in execution order.
    #[must_use]
    pub fn verified(&self) -> &[DurableLaw] {
        &self.verified
    }

    /// Number of verified laws.
    #[must_use]
    pub fn len(&self) -> usize {
        self.verified.len()
    }

    /// Whether zero laws were verified.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.verified.is_empty()
    }
}

/// Thin `Arc`-backed delegating `PolicyInbox` handle for backends that are `!Clone`
/// (such as `mnesis_inmemory::InMemoryStore`), allowing [`DurableInstance::open`] to
/// return a fresh handle backed by the same underlying state across drop-and-reopen.
pub struct SharedPolicyInbox<Backend> {
    inner: Arc<Backend>,
}

impl<Backend> Clone for SharedPolicyInbox<Backend> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<Backend> fmt::Debug for SharedPolicyInbox<Backend> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SharedPolicyInbox")
            .finish_non_exhaustive()
    }
}

impl<Backend> SharedPolicyInbox<Backend> {
    /// Wrap a backend in a shared delegating handle.
    #[must_use]
    pub fn new(backend: Backend) -> Self {
        Self {
            inner: Arc::new(backend),
        }
    }

    /// Wrap an existing `Arc<Backend>` in a shared delegating handle.
    #[must_use]
    pub fn from_arc(inner: Arc<Backend>) -> Self {
        Self { inner }
    }

    /// Borrow the underlying backend.
    #[must_use]
    pub fn inner(&self) -> &Backend {
        &self.inner
    }
}

impl<Backend: RawEventStore> RawEventStore for SharedPolicyInbox<Backend> {
    type Error = Backend::Error;
    type Stream = Backend::Stream;
    type AllPosition = Backend::AllPosition;
    type AllStream = Backend::AllStream;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner.append(id, expected_version, batch).await
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        self.inner.read_stream(id, from).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        self.inner.read_all(from).await
    }
}

impl<Backend: CommandInbox> CommandInbox for SharedPolicyInbox<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, Self::Error> {
        self.inner.transfer_authority(stream, expected).await
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, Self::Error> {
        self.inner.lookup_command(stream, key).await
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner.commit_command(stream, write).await
    }
}

impl<Backend: PolicyInbox> PolicyInbox for SharedPolicyInbox<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, Self::Error> {
        self.inner.read_policy(stream, key).await
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, Self::Error> {
        self.inner.compare_policy(stream, expected, value).await
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .commit_guarded(stream, expected_policy, write)
            .await
    }
}

/// One isolated storage instance that can be cleanly closed, dropped, and reopened
/// against the same underlying durable state (`DUR-09`, `DUR-17`, `OUT-01`, `OUT-04`,
/// `OUT-05`, `REM-02`).
///
/// # Exclusive-lock & async-teardown contract (embedded stores such as `FjallStore`)
///
/// Before every reopen (and before returning from a law), the conformance suite shuts
/// down every `RunningApp`, drops every `MnesisOutbox`, `MnesisReminders`, and
/// `Store<Self::Backend>` handle obtained from the previous `open()` call, and awaits
/// `self.close().await?` before invoking `self.open().await?`. Backends whose teardown
/// releases locks on a background I/O thread (such as `FjallStore::close`) await full
/// worker shutdown inside `close()`. Concurrent multi-writer laws (`DUR-13`, `PLACE-07`)
/// open the store once and share `Store::clone()` across independent hosts.
pub trait DurableInstance: Send + Sync + 'static {
    /// Concrete `mnesis-store` `PolicyInbox` backend under verification.
    type Backend: PolicyInbox + 'static;
    /// Fixture setup, reopen, or close error.
    type Error: Error + Send + Sync + 'static;

    /// Open (or reopen after full handle drop and [`close`](Self::close)) this instance's backend.
    fn open(&self) -> impl Future<Output = Result<Self::Backend, Self::Error>> + Send;

    /// Await complete teardown of any previously opened handle after the suite has
    /// dropped all `RunningApp` and `Store<Self::Backend>` references.
    ///
    /// Default is a no-op for in-memory or stateless network-pool fixtures; embedded
    /// disk stores (such as `FjallStore`) override this to await `FjallStore::close`.
    fn close(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        core::future::ready(Ok(()))
    }
}

/// Factory supplying fresh, mutually isolated [`DurableInstance`]s so every law
/// runs from pristine storage without cross-law state leakage.
pub trait DurableFixture: Send + Sync + 'static {
    /// Isolated storage instance type produced by this fixture.
    type Instance: DurableInstance<Error = Self::Error>;
    /// Fixture creation, reopen, or close error.
    type Error: Error + Send + Sync + 'static;

    /// Allocate a brand-new, empty, isolated storage instance for one law case.
    fn instance(&self) -> impl Future<Output = Result<Self::Instance, Self::Error>> + Send;
}

/// Typed backend error alias for concise conformance signatures.
pub type FixtureStoreError<Fixture> =
    <<<Fixture as DurableFixture>::Instance as DurableInstance>::Backend as RawEventStore>::Error;

/// A failing conformance law and its boxed, preserved typed cause.
///
/// Boxing `failure` keeps `Result<_, DurableConformanceError<_, _>>` compact on the
/// stack even when `SetupError` or `StoreError` is large (e.g. `FjallError`).
#[derive(Debug, thiserror::Error)]
#[error("durable conformance law {} failed: {failure}", law.code())]
pub struct DurableConformanceError<SetupError, StoreError> {
    /// The conformance law that failed.
    pub law: DurableLaw,
    /// Boxed stage and preserved typed cause of the failure.
    #[source]
    pub failure: Box<DurableConformanceFailure<SetupError, StoreError>>,
}

/// Stage and preserved typed cause of a durable conformance failure.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum DurableConformanceFailure<SetupError, StoreError> {
    /// Creating, reopening, or closing an isolated instance failed.
    #[error("fixture setup/lifecycle failed")]
    Setup(#[source] Box<SetupError>),
    /// A direct store operation failed unexpectedly (cause preserved without erasure).
    #[error("store operation failed unexpectedly")]
    Store(#[source] Box<StoreError>),
    /// Starting a Bombay `App` over the fixture's store failed.
    #[error("application startup failed")]
    AppStartup(#[source] Box<StartupError>),
    /// Shutting down a Bombay `App` failed (Law 2: preserved without erasure).
    #[error("application shutdown failed")]
    AppShutdown(#[source] Box<ShutdownError>),
    /// An operation completed with a different decision or refusal than required by the law.
    #[error("unexpected outcome: expected {expected}, observed {observed}")]
    UnexpectedOutcome {
        /// Human-readable description of the required outcome.
        expected: &'static str,
        /// Formatted representation of what was actually observed.
        observed: String,
    },
    /// A post-condition or storage invariant was violated.
    #[error("durable invariant violated: {detail}")]
    InvariantViolated {
        /// Description of the violated invariant.
        detail: String,
    },
}

/// Execute all twelve durable conformance laws against fresh isolated instances of `fixture`.
///
/// # Errors
/// Returns the first failing [`DurableLaw`] and its preserved typed cause.
pub async fn run_durable_conformance<Fixture: DurableFixture>(
    fixture: &Fixture,
) -> Result<
    DurableConformanceReport,
    DurableConformanceError<Fixture::Error, FixtureStoreError<Fixture>>,
> {
    let mut verified = Vec::with_capacity(DurableLaw::ALL.len());
    for law in DurableLaw::ALL {
        run_durable_law(fixture, law).await?;
        verified.push(law);
    }
    Ok(DurableConformanceReport { verified })
}

/// Execute one specific [`DurableLaw`] against a fresh isolated instance of `fixture`.
///
/// # Errors
/// Returns [`DurableConformanceError`] tagged with `law` if the backend violates it.
pub async fn run_durable_law<Fixture: DurableFixture>(
    fixture: &Fixture,
    law: DurableLaw,
) -> Result<(), DurableConformanceError<Fixture::Error, FixtureStoreError<Fixture>>> {
    let outcome = execute_law(fixture, law).await;
    outcome.map_err(|failure| DurableConformanceError {
        law,
        failure: Box::new(failure),
    })
}

async fn execute_law<Fixture: DurableFixture>(
    fixture: &Fixture,
    law: DurableLaw,
) -> Result<(), DurableConformanceFailure<Fixture::Error, FixtureStoreError<Fixture>>> {
    let instance = fixture.instance().await.map_err(setup_failure)?;
    match law {
        DurableLaw::Dur05AtomicBatch => laws_core::verify_dur05(&instance).await,
        DurableLaw::Dur07ConflictAndUncertainty => laws_core::verify_dur07(&instance).await,
        DurableLaw::Dur09CrashReopenRecovery => laws_core::verify_dur09(&instance).await,
        DurableLaw::Dur10SchemaUpcastAndQuarantine => laws_core::verify_dur10(&instance).await,
        DurableLaw::Dur13StaleEpochFencing => laws_fencing::verify_dur13(&instance).await,
        DurableLaw::Dur17SnapshotAndWakeSurvival => laws_fencing::verify_dur17(&instance).await,
        DurableLaw::Dur18PostCommitReadYourWrites => laws_fencing::verify_dur18(&instance).await,
        DurableLaw::Out01AtomicOutboxIntents => laws_effects::verify_out01(&instance).await,
        DurableLaw::Out04CrashSafeOutboxCheckpoints => laws_effects::verify_out04(&instance).await,
        DurableLaw::Out05RecipientOutboxDeduplication => {
            laws_effects::verify_out05(&instance).await
        }
        DurableLaw::Rem02AtomicReminderMutations => laws_effects::verify_rem02(&instance).await,
        DurableLaw::Place07AssignedEpochFencing => laws_fencing::verify_place07(&instance).await,
    }
}

type LawFailure<Instance> = DurableConformanceFailure<
    <Instance as DurableInstance>::Error,
    <<Instance as DurableInstance>::Backend as RawEventStore>::Error,
>;

type LawResult<Instance, Output = ()> = Result<Output, LawFailure<Instance>>;

type GuardedCommitResult<Instance> = Result<
    GuardedCommit<<<Instance as DurableInstance>::Backend as RawEventStore>::AllPosition>,
    AppendError<<<Instance as DurableInstance>::Backend as RawEventStore>::Error>,
>;

type FaultEntityResult<Instance, Output> = Result<
    Output,
    EntityError<
        CommitFaultStore<<Instance as DurableInstance>::Backend>,
        LedgerAccount,
        mnesis_store::JsonCodec,
        core::convert::Infallible,
    >,
>;

fn setup_failure<SetupError, StoreError>(
    cause: SetupError,
) -> DurableConformanceFailure<SetupError, StoreError> {
    DurableConformanceFailure::Setup(Box::new(cause))
}

fn store_failure<SetupError, StoreError>(
    cause: StoreError,
) -> DurableConformanceFailure<SetupError, StoreError> {
    DurableConformanceFailure::Store(Box::new(cause))
}

fn unexpected_outcome<SetupError, StoreError>(
    expected: &'static str,
    observed: impl fmt::Debug,
) -> DurableConformanceFailure<SetupError, StoreError> {
    DurableConformanceFailure::UnexpectedOutcome {
        expected,
        observed: format!("{observed:?}"),
    }
}

fn invariant_violated<SetupError, StoreError>(
    detail: impl Into<String>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    DurableConformanceFailure::InvariantViolated {
        detail: detail.into(),
    }
}

fn check_outcome_eq<Value, SetupError, StoreError>(
    actual: &Value,
    expected: &Value,
    label: &'static str,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>>
where
    Value: PartialEq + fmt::Debug,
{
    if actual == expected {
        Ok(())
    } else {
        Err(unexpected_outcome(label, actual))
    }
}

fn check_invariant<SetupError, StoreError>(
    condition: bool,
    detail: impl FnOnce() -> String,
) -> Result<(), DurableConformanceFailure<SetupError, StoreError>> {
    if condition {
        Ok(())
    } else {
        Err(invariant_violated(detail()))
    }
}

trait ResolutionLabel {
    fn variant_label(&self) -> &'static str;
}

impl<Backend, A, Codec, AuthorityCause> ResolutionLabel
    for Resolution<Backend, A, Codec, AuthorityCause>
where
    Backend: RawEventStore,
    A: Hosted,
    Codec: EventCodec<A>,
{
    fn variant_label(&self) -> &'static str {
        match self {
            Self::Committed { .. } => "Resolution::Committed",
            Self::Rejected(_) => "Resolution::Rejected",
            Self::Current(_) => "Resolution::Current",
            Self::Version(_) => "Resolution::Version",
            Self::HostingEpoch(_) => "Resolution::HostingEpoch",
            Self::Activated(_) => "Resolution::Activated",
            Self::WriterNotActive { .. } => "Resolution::WriterNotActive",
            Self::ReminderRefused(_) => "Resolution::ReminderRefused",
            Self::ReminderStore(_) => "Resolution::ReminderStore",
            Self::Recovered(_) => "Resolution::Recovered",
            Self::Missing => "Resolution::Missing",
            Self::Advance(_) => "Resolution::Advance",
            Self::Retention(_) => "Resolution::Retention",
            Self::Unreadable(_) => "Resolution::Unreadable",
            Self::Read(_) => "Resolution::Read",
            Self::Policy { .. } => "Resolution::Policy",
            Self::PolicyChanged { .. } => "Resolution::PolicyChanged",
            Self::Inbox(_) => "Resolution::Inbox",
            Self::Authority(_) => "Resolution::Authority",
            Self::Conflict { .. } => "Resolution::Conflict",
            Self::Regressed { .. } => "Resolution::Regressed",
            Self::ReplayRead { .. } => "Resolution::ReplayRead",
            Self::Quarantined(_) => "Resolution::Quarantined",
            Self::Prepare(_) => "Resolution::Prepare",
            Self::Uncertain(_) => "Resolution::Uncertain",
            Self::StorePoisoned => "Resolution::StorePoisoned",
        }
    }
}

fn map_outbox_error<SetupError, StoreError>(
    context: &'static str,
    err: MnesisOutboxError<StoreError>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match err {
        MnesisOutboxError::Read(cause) | MnesisOutboxError::Commit(AppendError::Store(cause)) => {
            DurableConformanceFailure::Store(Box::new(cause))
        }
        other => invariant_violated(format!("{context}: {other}")),
    }
}

fn map_reminder_error<SetupError, StoreError>(
    context: &'static str,
    err: MnesisRemindersError<StoreError>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match err {
        MnesisRemindersError::Read(cause)
        | MnesisRemindersError::Commit(AppendError::Store(cause)) => {
            DurableConformanceFailure::Store(Box::new(cause))
        }
        other => invariant_violated(format!("{context}: {other}")),
    }
}

fn map_repository_error<SetupError, StoreError, EncErr, DecErr>(
    context: &'static str,
    err: mnesis_store::StoreError<StoreError, EncErr, DecErr>,
) -> DurableConformanceFailure<SetupError, StoreError>
where
    StoreError: fmt::Display,
    EncErr: fmt::Display,
    DecErr: fmt::Display,
{
    match err {
        mnesis_store::StoreError::Adapter(cause) => {
            DurableConformanceFailure::Store(Box::new(cause))
        }
        other => invariant_violated(format!("{context}: {other}")),
    }
}

fn extract_entity_error<SetupError, StoreError, Agg, Codec, Authority>(
    context: &'static str,
    err: EntityError<impl RawEventStore<Error = StoreError>, Agg, Codec, Authority>,
) -> DurableConformanceFailure<SetupError, StoreError>
where
    Agg: Hosted,
    Codec: EventCodec<Agg>,
    Authority: crate::durable::placement::Assignments<Agg::Id>,
{
    match err {
        EntityError::Uncertain {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::UncertainDelivery {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::UncertainReminder {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::Issue(IssueError::Read(cause))
        | EntityError::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause)) => {
            DurableConformanceFailure::Store(Box::new(cause))
        }
        EntityError::Store(resolution) => match *resolution {
            Resolution::Read(cause)
            | Resolution::ReplayRead { cause, .. }
            | Resolution::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause))
            | Resolution::Authority(AuthorityError::Transfer {
                cause: TransferError::Uncertain(cause),
                ..
            })
            | Resolution::Uncertain(AppendError::Store(cause)) => {
                DurableConformanceFailure::Store(Box::new(cause))
            }
            Resolution::ReminderStore(cause) => map_reminder_error(context, cause),
            other => unexpected_outcome(context, other.variant_label()),
        },
        other => unexpected_outcome(context, other),
    }
}

fn extract_fault_entity_error<SetupError, StoreError>(
    context: &'static str,
    err: EntityError<
        CommitFaultStore<impl PolicyInbox<Error = StoreError> + 'static>,
        LedgerAccount,
        mnesis_store::JsonCodec,
        core::convert::Infallible,
    >,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match err {
        EntityError::Uncertain {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::UncertainDelivery {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::UncertainReminder {
            cause: Uncertainty::Store(AppendError::Store(cause)),
            ..
        }
        | EntityError::Issue(IssueError::Read(cause))
        | EntityError::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause)) => {
            extract_commit_fault_error(cause)
        }
        EntityError::Store(resolution) => match *resolution {
            Resolution::Read(cause)
            | Resolution::ReplayRead { cause, .. }
            | Resolution::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause))
            | Resolution::Authority(AuthorityError::Transfer {
                cause: TransferError::Uncertain(cause),
                ..
            })
            | Resolution::Uncertain(AppendError::Store(cause))
            | Resolution::ReminderStore(
                MnesisRemindersError::Read(cause)
                | MnesisRemindersError::Commit(AppendError::Store(cause)),
            ) => extract_commit_fault_error(cause),
            other => unexpected_outcome(context, other.variant_label()),
        },
        other => unexpected_outcome(context, other),
    }
}

type SingleLedgerApp<Backend, Codec> = RunningApp<
    (crate::HostedAggregate<LedgerAccount, Backend, Codec>, ()),
    ConfiguredStore<Backend, Codec>,
>;

/// Phase-scoped live-app runner guaranteeing `shutdown -> drop(store) -> instance.close()`
/// on both `Ok` and `Err` outcomes, including `App::start` failures.
async fn with_app<Instance, Output, Work>(
    instance: &Instance,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(
        &SingleLedgerApp<Instance::Backend, mnesis_store::JsonCodec>,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    with_aggregate_codec(
        instance,
        LedgerAccount,
        mnesis_store::JsonCodec::default(),
        work,
    )
    .await
}

/// Phase-scoped live-app runner with a custom aggregate and event codec, enforcing
/// full shutdown, handle drop, and `instance.close()` on every exit path.
async fn with_aggregate_codec<Instance, Agg, Codec, Output, Work>(
    instance: &Instance,
    aggregate: Agg,
    codec: Codec,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Agg: Hosted,
    Codec: EventCodec<Agg> + Send + Sync + 'static,
    Work: AsyncFnOnce(
        &RunningApp<
            (crate::HostedAggregate<Agg, Instance::Backend, Codec>, ()),
            ConfiguredStore<Instance::Backend, Codec>,
        >,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    let backend = instance.open().await.map_err(setup_failure)?;
    let store = Store::new(backend);
    let config = StoreConfig::new(store.clone()).codec(codec);
    let app = match App::new().store(config).actor(aggregate).start().await {
        Ok(app) => app,
        Err(startup_err) => {
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&app, &store).await;
    finish_phase(instance, app, store, outcome).await
}

/// Phase-scoped runner starting two independent `App`s sharing one opened `Store<Backend>`,
/// guaranteeing both `App`s shut down and all handles drop before `instance.close()`.
async fn with_two_apps<Instance, Output, Work>(
    instance: &Instance,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(
        &SingleLedgerApp<Instance::Backend, mnesis_store::JsonCodec>,
        &SingleLedgerApp<Instance::Backend, mnesis_store::JsonCodec>,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    let backend = instance.open().await.map_err(setup_failure)?;
    let store = Store::new(backend);
    let app_a = match App::new()
        .store(store.clone())
        .actor(LedgerAccount)
        .start()
        .await
    {
        Ok(app) => app,
        Err(startup_err) => {
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let app_b = match App::new()
        .store(store.clone())
        .actor(LedgerAccount)
        .start()
        .await
    {
        Ok(app) => app,
        Err(startup_err) => {
            drop(app_a.shutdown().await);
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&app_a, &app_b, &store).await;
    let shutdown_b = app_b.shutdown().await;
    let shutdown_a = app_a.shutdown().await;
    drop(store);
    let closed = instance.close().await;
    let value = outcome?;
    shutdown_b.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    shutdown_a.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    closed.map_err(setup_failure)?;
    Ok(value)
}

/// Phase-scoped runner wrapping the opened backend in an internal [`CommitFaultStore`] for
/// `DUR-07` and `DUR-18`, alongside a direct handle to the underlying `Store<Backend>` and
/// an optional second cold `App` over the raw store.
async fn with_commit_fault_apps<Instance, Output, Work>(
    instance: &Instance,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(
        &SingleLedgerApp<CommitFaultStore<Instance::Backend>, mnesis_store::JsonCodec>,
        &SingleLedgerApp<Instance::Backend, mnesis_store::JsonCodec>,
        &CommitFaultController,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    let backend = instance.open().await.map_err(setup_failure)?;
    let raw_store = Store::new(backend);
    let fault_store = CommitFaultStore::new(raw_store.clone());
    let controller = fault_store.controller();
    let fault_app = match App::new()
        .store(Store::new(fault_store))
        .actor(LedgerAccount)
        .start()
        .await
    {
        Ok(app) => app,
        Err(startup_err) => {
            drop(raw_store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let cold_app = match App::new()
        .store(raw_store.clone())
        .actor(LedgerAccount)
        .start()
        .await
    {
        Ok(app) => app,
        Err(startup_err) => {
            drop(fault_app.shutdown().await);
            drop(raw_store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&fault_app, &cold_app, &controller, &raw_store).await;
    controller.disarm();
    let shutdown_cold = cold_app.shutdown().await;
    let shutdown_fault = fault_app.shutdown().await;
    drop(raw_store);
    let closed = instance.close().await;
    let value = outcome?;
    shutdown_cold.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    shutdown_fault.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    closed.map_err(setup_failure)?;
    Ok(value)
}

async fn finish_phase<Instance, Actors, StoreState, Output>(
    instance: &Instance,
    app: RunningApp<Actors, StoreState>,
    store: Store<Instance::Backend>,
    outcome: LawResult<Instance, Output>,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Actors: crate::Registrations,
{
    let shutdown = app.shutdown().await;
    drop(store);
    let closed = instance.close().await;
    let value = outcome?;
    shutdown.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    closed.map_err(setup_failure)?;
    Ok(value)
}

const fn assert_send_sync_unpin_static<Target: Send + Sync + Unpin + 'static>() {}
const fn assert_send_sync_static<Target: Send + Sync + 'static>() {}
const fn assert_send_unpin_static<Target: Send + Unpin + 'static>() {}

const _: () = {
    assert_send_sync_unpin_static::<DurableLaw>();
    assert_send_sync_unpin_static::<DurableConformanceReport>();
    assert_send_sync_unpin_static::<FaultMode>();
};

#[expect(
    dead_code,
    reason = "compile-time Send/Sync/Unpin/'static contract assertions for generic public types"
)]
const fn assert_generic_public_contract_traits<
    Backend: PolicyInbox + 'static,
    Fixture: DurableFixture,
    SetupError: Send + Sync + 'static,
    StoreError: Send + Sync + 'static,
>() {
    assert_send_sync_unpin_static::<SharedPolicyInbox<Backend>>();
    assert_send_sync_static::<FaultyPolicyInbox<Backend>>();
    assert_send_sync_unpin_static::<FaultyStoreError<StoreError>>();
    assert_send_sync_unpin_static::<FaultyEventStream<StoreError>>();
    assert_send_sync_unpin_static::<FaultyAllStream<Backend::AllPosition, StoreError>>();
    assert_send_sync_unpin_static::<FaultyDurableFixture<Fixture>>();
    assert_send_sync_static::<FaultyDurableInstance<Fixture>>();
    // StartupError and ShutdownError retain `Box<dyn Any + Send>` panic payloads, so the
    // error envelope is `Send + Unpin + 'static` rather than `Sync`.
    assert_send_unpin_static::<DurableConformanceError<SetupError, StoreError>>();
    assert_send_unpin_static::<DurableConformanceFailure<SetupError, StoreError>>();
}
