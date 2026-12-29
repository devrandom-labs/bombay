//! Portable durable storage and runtime conformance suite for Bombay's native
//! `mnesis` + `mnesis-store` integration.
//!
//! Downstream storage adapters (`mnesis-inmemory`, `mnesis-fjall`, SQL backends,
//! or any other [`DurableStoreBackend`]) implement [`DurableFixture`] and
//! [`DurableInstance`] and verify all sixteen durable runtime laws with
//! [`run_durable_conformance`] or individual laws with [`run_durable_law`].
//!
//! ```
//! # use std::convert::Infallible;
//! # use bombay::testing::conformance::durable::{
//! #     DurableFixture, DurableInstance, DurableLaw, run_durable_conformance,
//! # };
//! # use bombay_durable_drivers::memory::InMemoryStore;
//! use mnesis_store::Store;
//!
//! struct MemoryInstance {
//!     store: Store<InMemoryStore>,
//! }
//!
//! impl DurableInstance for MemoryInstance {
//!     type Backend = InMemoryStore;
//!     type Error = Infallible;
//!
//!     async fn open(&self) -> Result<Store<Self::Backend>, Self::Error> {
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
//!             store: Store::new(InMemoryStore::new()),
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

mod commit_fault;
mod faults;
mod jobs;
mod laws_core;
mod laws_fencing;
mod laws_jobs;
mod laws_reads;
mod laws_recovery;
mod model;

pub use faults::{
    FaultMode, FaultyAllStream, FaultyDurableFixture, FaultyDurableInstance, FaultyEventStream,
    FaultyPolicyInbox, FaultyStoreError,
};

use core::error::Error;
use core::fmt;
use core::future::Future;

use mnesis_store::inbox::{GuardedCommit, InboxError};
use mnesis_store::{AppendError, RawEventStore, RepositoryError, Store};

use crate::application::{App, RunningApp};
use crate::durable::{
    AdvanceError, AuthorityError, DurableStoreBackend, Entities, EntityError, EventCodec, Hosted,
    IssueError, Resolution, SharedError, StoreConfig, TransferError, Uncertainty,
};
use crate::{ShutdownError, StartupError};

use commit_fault::{CommitFaultController, CommitFaultStore, extract_commit_fault_error};
use model::LedgerAccount;

/// The sixteen durable storage and runtime laws verified by the portable conformance suite.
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
    /// A job exists exactly when the command that asked for it committed (`JOB-01`).
    Job01AtomicEnqueue,
    /// A unique scheduled job is set, retried and cancelled by events alone (`JOB-02`).
    Job02AtomicScheduleAndCancel,
    /// A claim whose runner died is run once more and told so (`JOB-03`).
    Job03LapsedClaimIsRunOnce,
    /// Claims and settlements survive a reopen and refuse stale writers (`JOB-04`).
    Job04CrashSafeClaims,
    /// A recipient applies one delivery once, warm or cold (`JOB-05`).
    Job05RecipientDeduplication,
    /// The attempt count outlives its runners; a spent job is kept (`JOB-06`).
    Job06RetryBudgetAndDiscard,
    /// An entity refuses its own cancelled job, or one it cannot judge yet (`JOB-07`).
    Job07SupersededSelfJobRefused,
    /// Due instants are inclusive; missed occurrences follow their policy (`JOB-08`).
    Job08MissedOccurrences,
    /// Placement-authority supersession and assigned-mode epoch fencing (`PLACE-07`).
    Place07AssignedEpochFencing,
}

impl DurableLaw {
    /// All sixteen durable laws in canonical execution order.
    pub const ALL: [Self; 16] = [
        Self::Dur05AtomicBatch,
        Self::Dur07ConflictAndUncertainty,
        Self::Dur09CrashReopenRecovery,
        Self::Dur10SchemaUpcastAndQuarantine,
        Self::Dur13StaleEpochFencing,
        Self::Dur17SnapshotAndWakeSurvival,
        Self::Dur18PostCommitReadYourWrites,
        Self::Job01AtomicEnqueue,
        Self::Job02AtomicScheduleAndCancel,
        Self::Job03LapsedClaimIsRunOnce,
        Self::Job04CrashSafeClaims,
        Self::Job05RecipientDeduplication,
        Self::Job06RetryBudgetAndDiscard,
        Self::Job07SupersededSelfJobRefused,
        Self::Job08MissedOccurrences,
        Self::Place07AssignedEpochFencing,
    ];

    /// Stable law identifier (e.g. `"DUR-05"`, `"JOB-01"`, `"PLACE-07"`).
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
            Self::Job01AtomicEnqueue => "JOB-01",
            Self::Job02AtomicScheduleAndCancel => "JOB-02",
            Self::Job03LapsedClaimIsRunOnce => "JOB-03",
            Self::Job04CrashSafeClaims => "JOB-04",
            Self::Job05RecipientDeduplication => "JOB-05",
            Self::Job06RetryBudgetAndDiscard => "JOB-06",
            Self::Job07SupersededSelfJobRefused => "JOB-07",
            Self::Job08MissedOccurrences => "JOB-08",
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

/// One isolated storage instance that can be cleanly closed, dropped, and reopened
/// against the same underlying durable state (`DUR-09`, `DUR-17`, `JOB-01` to `JOB-08`).
///
/// # Exclusive-lock & async-teardown contract (embedded stores such as `FjallStore`)
///
/// Before every reopen (and before returning from a law), the conformance suite shuts
/// down every `RunningApp`, drops every `JobQueue` and `Store<Self::Backend>`
/// handle obtained from the previous `open()` call, and awaits
/// `self.close().await?` before invoking `self.open().await?`. Backends whose teardown
/// releases locks on a background I/O thread (such as `FjallStore::close`) await full
/// worker shutdown inside `close()`. Concurrent multi-writer laws (`DUR-13`, `PLACE-07`)
/// open the store once and share `Store::clone()` across independent hosts.
pub trait DurableInstance: Send + Sync + 'static {
    /// Concrete `mnesis-store` backend under verification.
    type Backend: DurableStoreBackend;
    /// Fixture setup, reopen, or close error.
    type Error: Error + Send + Sync + 'static;

    /// Open (or reopen after full handle drop and [`close`](Self::close)) this instance's store.
    ///
    /// A backend that lives in memory returns a clone of one [`Store`], which shares its state.
    fn open(&self) -> impl Future<Output = Result<Store<Self::Backend>, Self::Error>> + Send;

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
    /// The store failed under an aggregate call; `cause.downcast_ref::<StoreError>()` returns
    /// the backend's own error.
    #[error("store operation failed under an aggregate call")]
    EntityStore(#[source] SharedError),
    /// The store failed under a job queue or its state table;
    /// `cause.downcast_ref::<StoreError>()` returns the backend's own table error.
    #[error("store operation failed under a job queue")]
    TableStore(#[source] SharedError),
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

/// Execute all sixteen durable conformance laws against fresh isolated instances of `fixture`.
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
        DurableLaw::Dur09CrashReopenRecovery => laws_recovery::verify_dur09(&instance).await,
        DurableLaw::Dur10SchemaUpcastAndQuarantine => laws_recovery::verify_dur10(&instance).await,
        DurableLaw::Dur13StaleEpochFencing => laws_fencing::verify_dur13(&instance).await,
        DurableLaw::Dur17SnapshotAndWakeSurvival => laws_fencing::verify_dur17(&instance).await,
        DurableLaw::Dur18PostCommitReadYourWrites => laws_reads::verify_dur18(&instance).await,
        DurableLaw::Job01AtomicEnqueue
        | DurableLaw::Job02AtomicScheduleAndCancel
        | DurableLaw::Job03LapsedClaimIsRunOnce
        | DurableLaw::Job04CrashSafeClaims
        | DurableLaw::Job05RecipientDeduplication
        | DurableLaw::Job06RetryBudgetAndDiscard
        | DurableLaw::Job07SupersededSelfJobRefused
        | DurableLaw::Job08MissedOccurrences => laws_jobs::verify(law, &instance).await,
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

fn inbox_failure<SetupError, StoreError>(
    err: InboxError<StoreError>,
) -> DurableConformanceFailure<SetupError, StoreError>
where
    StoreError: fmt::Display,
{
    match err {
        InboxError::NotApplied(cause) | InboxError::Store(cause) => store_failure(cause),
        other => invariant_violated(format!("unrecognized inbox error: {other}")),
    }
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

impl<A: Hosted> ResolutionLabel for Resolution<A> {
    fn variant_label(&self) -> &'static str {
        match self {
            Self::Committed { .. } => "Resolution::Committed",
            Self::Rejected(_) => "Resolution::Rejected",
            Self::Current(_) => "Resolution::Current",
            Self::Version(_) => "Resolution::Version",
            Self::HostingEpoch(_) => "Resolution::HostingEpoch",
            Self::Activated(_) => "Resolution::Activated",
            Self::NotApplied(_) => "Resolution::NotApplied",
            Self::JobRefused(_) => "Resolution::JobRefused",
            Self::Recovered { .. } => "Resolution::Recovered",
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

fn map_repository_error<SetupError, StoreError, EncErr, DecErr>(
    context: &'static str,
    err: RepositoryError<StoreError, EncErr, DecErr>,
) -> DurableConformanceFailure<SetupError, StoreError>
where
    StoreError: fmt::Display,
    EncErr: fmt::Display,
    DecErr: fmt::Display,
{
    match err {
        RepositoryError::Adapter(cause) => store_failure(cause),
        other => invariant_violated(format!("{context}: {other}")),
    }
}

/// Attribute an aggregate call's failure: `on_store_cause` receives the shared store cause.
fn attribute_entity_error<Agg: Hosted, SetupError, StoreError>(
    context: &'static str,
    err: EntityError<Agg>,
    on_store_cause: impl FnOnce(SharedError) -> DurableConformanceFailure<SetupError, StoreError>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    match err {
        EntityError::Uncertain {
            cause: Uncertainty::Store(append_err),
            ..
        }
        | EntityError::UncertainJob {
            cause: Uncertainty::Store(append_err),
            ..
        } => match *append_err {
            AppendError::NotApplied(cause) | AppendError::Store(cause) => on_store_cause(cause),
            other => unexpected_outcome(context, other),
        },
        EntityError::Issue(IssueError::Read(cause))
        | EntityError::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause)) => {
            on_store_cause(cause)
        }
        EntityError::Store(resolution) => match *resolution {
            Resolution::Read(cause)
            | Resolution::ReplayRead { cause, .. }
            | Resolution::Advance(AdvanceError::Read(cause) | AdvanceError::Uncertain(cause))
            | Resolution::Authority(AuthorityError::Transfer {
                cause: TransferError::Uncertain(cause),
                ..
            })
            | Resolution::Uncertain(AppendError::NotApplied(cause) | AppendError::Store(cause)) => {
                on_store_cause(cause)
            }
            other => unexpected_outcome(context, other.variant_label()),
        },
        other => unexpected_outcome(context, other),
    }
}

fn extract_entity_error<Agg: Hosted, SetupError, StoreError>(
    context: &'static str,
    err: EntityError<Agg>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    attribute_entity_error(context, err, DurableConformanceFailure::EntityStore)
}

fn extract_fault_entity_error<SetupError, StoreError: Error + 'static>(
    context: &'static str,
    err: EntityError<LedgerAccount>,
) -> DurableConformanceFailure<SetupError, StoreError> {
    attribute_entity_error(context, err, extract_commit_fault_error)
}

/// A live application hosting one aggregate, and the handle of its entities.
struct AggregateApp<Agg: Hosted> {
    app: RunningApp,
    entities: Entities<Agg>,
}

impl<Agg: Hosted> AggregateApp<Agg> {
    async fn start<Backend, Codec>(
        store: StoreConfig<Backend, Codec>,
        aggregate: Agg,
    ) -> Result<Self, StartupError>
    where
        Backend: DurableStoreBackend,
        Codec: EventCodec<Agg> + Send + Sync + 'static,
    {
        let mut app = App::begin().store(store).open().await?;
        let entities = app.entity(aggregate).await?;
        let app = app.ready().await?;
        Ok(Self { app, entities })
    }
}

/// Phase-scoped live-app runner guaranteeing `shutdown -> drop(store) -> instance.close()`
/// on both `Ok` and `Err` outcomes, including startup failures.
async fn with_app<Instance, Output, Work>(
    instance: &Instance,
    work: Work,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
    Work: AsyncFnOnce(
        &Entities<LedgerAccount>,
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
    Work: AsyncFnOnce(&Entities<Agg>, &Store<Instance::Backend>) -> LawResult<Instance, Output>,
{
    let store = instance.open().await.map_err(setup_failure)?;
    let config = StoreConfig::new(store.clone()).codec(codec);
    let AggregateApp { app, entities } = match AggregateApp::start(config, aggregate).await {
        Ok(started) => started,
        Err(startup_err) => {
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&entities, &store).await;
    drop(entities);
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
        &Entities<LedgerAccount>,
        &Entities<LedgerAccount>,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    let store = instance.open().await.map_err(setup_failure)?;
    let first = match AggregateApp::start(StoreConfig::new(store.clone()), LedgerAccount).await {
        Ok(started) => started,
        Err(startup_err) => {
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let second = match AggregateApp::start(StoreConfig::new(store.clone()), LedgerAccount).await {
        Ok(started) => started,
        Err(startup_err) => {
            drop(first.app.shutdown().await);
            drop(store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&first.entities, &second.entities, &store).await;
    let shutdown_second = second.app.shutdown().await;
    let shutdown_first = first.app.shutdown().await;
    drop((first.entities, second.entities, store));
    let closed = instance.close().await;
    let value = outcome?;
    shutdown_second.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    shutdown_first.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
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
        &Entities<LedgerAccount>,
        &Entities<LedgerAccount>,
        &CommitFaultController,
        &Store<Instance::Backend>,
    ) -> LawResult<Instance, Output>,
{
    let raw_store = instance.open().await.map_err(setup_failure)?;
    let fault_store = CommitFaultStore::new(raw_store.clone());
    let controller = fault_store.controller();
    let faulty = StoreConfig::new(Store::new(fault_store));
    let faulty = match AggregateApp::start(faulty, LedgerAccount).await {
        Ok(started) => started,
        Err(startup_err) => {
            drop(raw_store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let cold = match AggregateApp::start(StoreConfig::new(raw_store.clone()), LedgerAccount).await {
        Ok(started) => started,
        Err(startup_err) => {
            drop(faulty.app.shutdown().await);
            drop(raw_store);
            drop(instance.close().await);
            return Err(DurableConformanceFailure::AppStartup(Box::new(startup_err)));
        }
    };
    let outcome = work(&faulty.entities, &cold.entities, &controller, &raw_store).await;
    controller.disarm();
    let shutdown_cold = cold.app.shutdown().await;
    let shutdown_fault = faulty.app.shutdown().await;
    drop((faulty.entities, cold.entities, raw_store));
    let closed = instance.close().await;
    let value = outcome?;
    shutdown_cold.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    shutdown_fault.map_err(|err| DurableConformanceFailure::AppShutdown(Box::new(err)))?;
    closed.map_err(setup_failure)?;
    Ok(value)
}

async fn finish_phase<Instance, Backend, Output>(
    instance: &Instance,
    app: RunningApp,
    store: Store<Backend>,
    outcome: LawResult<Instance, Output>,
) -> LawResult<Instance, Output>
where
    Instance: DurableInstance,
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
    Backend: DurableStoreBackend,
    Fixture: DurableFixture,
    SetupError: Send + Sync + 'static,
    StoreError: Send + Sync + 'static,
>() {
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
