//! Typed `mnesis` aggregates hosted directly on `bombay::App`: their commands,
//! rejections, single writer per ID and uncertain commits.
#![cfg(feature = "durable")]

mod application_support;
#[macro_use]
#[path = "durable_whitebox/delegated_backend.rs"]
mod delegated_backend;

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use std::sync::{Arc, Mutex, PoisonError};

use application_support::within;
use bombay::durable::{
    Accepted, EntityError, Handled, Hosted, InterruptedBy, Namespace, Recorded, StoreConfig,
    Uncertainty,
};
use bombay::entity::EntityCapacity;
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::prelude::*;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use delegated_backend::OverMemory;
use futures_util::StreamExt;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::{AppendError, PendingBatch, RawEventStore, Store, StreamKey};
use serde::{Deserialize, Serialize};
use tokio::sync::{Barrier, Semaphore};

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum Movement {
    Deposited(u64),
    Withdrawn(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Balance(u64);

impl AggregateState for Balance {
    type Event = Movement;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &Movement) -> Self {
        match event {
            Movement::Deposited(amount) => self.0.checked_add(*amount),
            Movement::Withdrawn(amount) => self.0.checked_sub(*amount),
        }
        .map(Self)
        .expect("the handlers only emit movements the balance can absorb")
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("withdrawing {requested} exceeds the balance {balance}")]
struct Overdrawn {
    balance: u64,
    requested: u64,
}

#[mnesis::aggregate(state = Balance, error = Overdrawn, id = String)]
struct Wallet;

struct Deposit(u64);

struct Withdraw(u64);

impl Handle<Deposit> for Wallet {
    fn handle(
        _: &Balance,
        Deposit(amount): Deposit,
    ) -> Result<Option<Events<Movement>>, Overdrawn> {
        Ok(Some(Events::new(Movement::Deposited(amount))))
    }
}

impl Handle<Withdraw> for Wallet {
    fn handle(
        balance: &Balance,
        Withdraw(requested): Withdraw,
    ) -> Result<Option<Events<Movement>>, Overdrawn> {
        match requested {
            0 => Ok(None),
            requested if requested > balance.0 => Err(Overdrawn {
                balance: balance.0,
                requested,
            }),
            requested => Ok(Some(Events::new(Movement::Withdrawn(requested)))),
        }
    }
}

/// What the faulty store does with a guarded commit to its stream.
#[derive(Clone, Copy)]
enum Disruption {
    /// Wait for the test to release the first commit before writing it.
    Hold,
    /// Write the commit, then report a store error as if its reply was lost.
    LoseReply,
    /// Write the commit, then unwind as if the job panicked before returning.
    PanicAfterCommit,
}

/// One [`Disruption`] of the guarded commits to one stream.
struct Fault {
    stream: StreamKey,
    disruption: Disruption,
}

impl Fault {
    fn on(stream: &[u8], disruption: Disruption) -> Self {
        Self {
            stream: StreamKey::from_slice(stream),
            disruption,
        }
    }
}

/// The test's handle on held commits: arrivals and releases.
struct Gate {
    arrived: Semaphore,
    release: Semaphore,
}

/// An in-memory store that injects one [`Fault`] into guarded commits.
struct FaultyStore {
    inner: Store<InMemoryStore>,
    fault: Arc<Mutex<Option<Fault>>>,
    gate: Arc<Gate>,
}

impl OverMemory for FaultyStore {
    fn memory(&self) -> &InMemoryStore {
        self.inner.raw()
    }
}

delegate_durable_backend!(FaultyStore);

impl RawEventStore for FaultyStore {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;
    type AllPosition = InMemoryAllPos;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<InMemoryAllPos, AppendError<InMemoryStoreError>> {
        self.inner.append(id, expected_version, batch).await
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, InMemoryStoreError> {
        self.inner.read_stream(id, from).await
    }

    async fn read_all(
        &self,
        from: Option<InMemoryAllPos>,
    ) -> Result<Self::AllStream, InMemoryStoreError> {
        self.inner.read_all(from).await
    }
}

impl CommandInbox for FaultyStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<InMemoryStoreError>> {
        self.inner.raw().transfer_authority(stream, expected).await
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        self.inner.raw().lookup_command(stream, key).await
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        self.inner.raw().commit_command(stream, write).await
    }
}

impl PolicyInbox for FaultyStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<InMemoryStoreError>> {
        self.inner.raw().read_policy(stream, key).await
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<InMemoryStoreError>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        let disruption = self.disruption_of(stream);
        if let Some(Disruption::Hold) = disruption {
            self.gate.arrived.add_permits(1);
            self.gate
                .release
                .acquire()
                .await
                .expect("the test keeps the release gate open")
                .forget();
        }
        let committed = self
            .inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await?;
        match disruption {
            Some(Disruption::LoseReply) => {
                Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow))
            }
            Some(Disruption::PanicAfterCommit) => {
                panic!("faulty store unwinds after persisting guarded commit")
            }
            Some(Disruption::Hold) | None => Ok(committed),
        }
    }
}

impl FaultyStore {
    fn disruption_of(&self, stream: &StreamKey) -> Option<Disruption> {
        let mut fault = self.fault.lock().unwrap_or_else(PoisonError::into_inner);
        let disruption = fault
            .as_ref()
            .filter(|fault| fault.stream == *stream)
            .map(|fault| fault.disruption);
        // Only the first commit is held; every later one is written at once.
        if let Some(Disruption::Hold) = disruption {
            *fault = None;
        }
        disruption
    }
}

/// A running wallet application and the test's view of its store.
struct Bank {
    app: RunningApp,
    wallets: Entities<Wallet>,
    store: Store<InMemoryStore>,
    fault: Arc<Mutex<Option<Fault>>>,
    gate: Arc<Gate>,
}

impl Bank {
    async fn open(fault: Option<Fault>) -> Self {
        let store = InMemoryStore::new().into_store();
        let fault = Arc::new(Mutex::new(fault));
        let gate = Arc::new(Gate {
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
        });
        let faulty = FaultyStore {
            inner: store.clone(),
            fault: Arc::clone(&fault),
            gate: Arc::clone(&gate),
        };
        let mut app = within(App::begin().store(faulty).open())
            .await
            .expect("the wallet application starts");
        let wallets = within(app.entity(Wallet))
            .await
            .expect("the wallet application starts");
        let app = within(app.ready())
            .await
            .expect("the wallet application starts");
        Self {
            app,
            wallets,
            store,
            fault,
            gate,
        }
    }

    fn wallet(&self, id: &str) -> EntityRef<Wallet> {
        self.wallets.get(id)
    }

    /// The version of every event the store holds for `id`, in order.
    async fn versions(&self, id: &str) -> Vec<u64> {
        let events = self
            .store
            .read_stream(&StreamKey::from_slice(id.as_bytes()), Version::INITIAL)
            .await
            .expect("the in-memory stream reads");
        events
            .map(|event| event.expect("a stored event").version().as_u64())
            .collect()
            .await
    }

    async fn close(self) {
        within(self.app.shutdown())
            .await
            .expect("the wallet application retires cleanly");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_command_type_runs_its_own_handler_and_appends_its_events() {
    let bank = Bank::open(None).await;
    let alice = bank.wallet("alice");

    let deposited = within(alice.handle(Deposit(5))).await;
    let withdrawn = within(alice.handle(Withdraw(3))).await;
    let unchanged = within(alice.handle(Withdraw(0))).await;

    assert_eq!(deposited.expect("deposit"), Decision::Changed(Balance(5)));
    assert_eq!(
        withdrawn.expect("withdrawal"),
        Decision::Changed(Balance(2))
    );
    assert_eq!(
        unchanged.expect("empty withdrawal"),
        Decision::NoOp(Balance(2))
    );
    assert_eq!(bank.versions("alice").await, [1, 2]);
    assert_eq!(within(alice.state()).await.expect("state"), Balance(2));
    bank.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_command_returns_its_rejection_and_appends_nothing() {
    let bank = Bank::open(None).await;
    let alice = bank.wallet("alice");
    within(alice.handle(Deposit(2)))
        .await
        .expect("the opening deposit commits");

    let rejected_id = within(alice.issue_command_id())
        .await
        .expect("issue command id");
    let rejected = within(alice.handle_with_id(rejected_id, b"withdraw-10", Withdraw(10))).await;

    assert_eq!(
        rejected.expect("a domain rejection is a decision"),
        Handled::Decided(Decision::Rejected(Overdrawn {
            balance: 2,
            requested: 10
        }))
    );
    assert_eq!(
        within(alice.recover(rejected_id, b"withdraw-10"))
            .await
            .expect("recover"),
        None,
        "a rejected command writes no receipt record"
    );
    assert_eq!(bank.versions("alice").await, [1]);
    assert_eq!(within(alice.state()).await.expect("state"), Balance(2));
    bank.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commands_to_one_id_run_in_order_while_other_ids_proceed() {
    let bank = Bank::open(Some(Fault::on(b"alice", Disruption::Hold))).await;
    let alice = Arc::new(bank.wallet("alice"));
    let bob = bank.wallet("bob");
    let first = tokio::spawn({
        let alice = Arc::clone(&alice);
        async move { alice.handle(Deposit(5)).await }
    });
    within(bank.gate.arrived.acquire())
        .await
        .expect("the arrival gate stays open")
        .forget();
    let second = tokio::spawn({
        let alice = Arc::clone(&alice);
        async move { alice.handle(Deposit(7)).await }
    });

    let other = within(bob.handle(Deposit(3))).await;
    let second_waited = !second.is_finished();
    bank.gate.release.add_permits(1);
    let first = within(first).await.expect("the first command's task joins");
    let second = within(second)
        .await
        .expect("the second command's task joins");

    assert_eq!(other.expect("bob's deposit"), Decision::Changed(Balance(3)));
    assert!(second_waited, "alice's second command waits for her first");
    assert_eq!(
        first.expect("the first deposit"),
        Decision::Changed(Balance(5))
    );
    assert_eq!(
        second.expect("the second deposit"),
        Decision::Changed(Balance(12))
    );
    assert_eq!(bank.versions("alice").await, [1, 2]);
    drop(alice);
    bank.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_reply_is_lost_is_uncertain_not_failed() {
    let bank = Bank::open(Some(Fault::on(b"carol", Disruption::LoseReply))).await;
    let carol = bank.wallet("carol");

    let lost = within(carol.handle(Deposit(4))).await;
    *bank.fault.lock().unwrap_or_else(PoisonError::into_inner) = None;

    let Err(EntityError::Uncertain {
        command,
        cause: Uncertainty::Store(ref append_err),
    }) = lost
    else {
        panic!("expected uncertain store error carrying command identity, got {lost:?}");
    };
    let AppendError::Store(ref cause) = **append_err else {
        panic!("expected AppendError::Store cause, got {append_err:?}");
    };
    assert!(matches!(
        cause.downcast_ref(),
        Some(InMemoryStoreError::GlobalSeqOverflow)
    ));
    assert_eq!(
        within(carol.recover(command, &[])).await.expect("recover"),
        Some(Recorded {
            accepted: Accepted::Changed(()),
            version: Some(Version::INITIAL),
        })
    );
    assert_eq!(bank.versions("carol").await, [1]);
    assert_eq!(within(carol.state()).await.expect("state"), Balance(4));
    bank.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_whose_job_panics_after_submission_is_uncertain_and_recoverable() {
    let bank = Bank::open(Some(Fault::on(b"erin", Disruption::PanicAfterCommit))).await;
    let erin = bank.wallet("erin");

    let unwound = within(erin.handle(Deposit(9))).await;
    *bank.fault.lock().unwrap_or_else(PoisonError::into_inner) = None;

    let Err(EntityError::Uncertain {
        command,
        cause: Uncertainty::Interrupted(InterruptedBy::Panic(_)),
    }) = unwound
    else {
        panic!("expected uncertain panic carrying command identity, got {unwound:?}");
    };
    // Wait for the panicked activation to finish draining before rehydrating a fresh one.
    let _retired = within(erin.retire()).await;
    assert_eq!(
        within(erin.recover(command, &[])).await.expect("recover"),
        Some(Recorded {
            accepted: Accepted::Changed(()),
            version: Some(Version::INITIAL),
        })
    );
    assert_eq!(bank.versions("erin").await, [1]);
    assert_eq!(within(erin.state()).await.expect("state"), Balance(9));
    let report = within(bank.app.shutdown_with_report())
        .await
        .expect("shutdown collects the panicked activation report");
    assert_eq!(report.families().len(), 1);
    assert!(report.families()[0].evidence::<Wallet>().is_some());
    assert!(report.families()[0].evidence::<Points>().is_none());
}

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum PointEvent {
    Awarded(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Score(u64);

impl AggregateState for Score {
    type Event = PointEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, PointEvent::Awarded(points): &PointEvent) -> Self {
        Self(self.0 + points)
    }
}

#[mnesis::aggregate(state = Score, error = Infallible, id = String)]
struct Points;

struct Award(u64);

impl Handle<Award> for Points {
    fn handle(_: &Score, Award(points): Award) -> Result<Option<Events<PointEvent>>, Infallible> {
        Ok(Some(Events::new(PointEvent::Awarded(points))))
    }
}

fn protocol(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol name")
}

fn shared_namespace(family: &str) -> Namespace {
    Namespace::new(
        DeploymentId::try_from(Box::<str>::from("deployment")).expect("deployment"),
        TenantId::try_from(Box::<str>::from("tenant")).expect("tenant"),
        protocol(family),
        "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .expect("controller"),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_aggregates_sharing_an_id_isolate_by_family_and_respect_custom_capacity() {
    // Un-isolated multi-aggregate registrations are refused on both
    // dedicated and shared-namespace stores.
    let mut app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("the store opens");
    within(app.entity(Wallet))
        .await
        .expect("the first aggregate starts");
    let dedicated_collision = within(app.entity(Points)).await;
    assert!(matches!(
        dedicated_collision,
        Err(StartupError::SharedStreamSpace { .. })
    ));

    let mut app = within(
        App::begin()
            .store(StoreConfig::<InMemoryStore>::default().namespace(shared_namespace("shared")))
            .open(),
    )
    .await
    .expect("the store opens");
    within(app.entity(Wallet))
        .await
        .expect("the first aggregate starts");
    let namespaced_collision = within(app.entity(Points)).await;
    assert!(matches!(
        namespaced_collision,
        Err(StartupError::SharedStreamSpace { .. })
    ));

    // Per-aggregate `.family(..)` isolates stream keys, writer epochs and states
    // under the same entity ID ("alice"), and custom `EntityCapacity` (> 32 standard
    // residents) admits 40 simultaneous resident IDs cleanly.
    let capacity = EntityCapacity::new(
        NonZeroUsize::new(4).expect("hydrations"),
        NonZeroUsize::new(64).expect("residents"),
    )
    .expect("valid capacity");
    let config = StoreConfig::<InMemoryStore>::default()
        .namespace(shared_namespace("default"))
        .capacity(capacity);
    let mut app = within(App::begin().store(config).open())
        .await
        .expect("isolated multi-aggregate application starts");
    let wallets = within(app.entity(Wallet.family(protocol("wallet"))))
        .await
        .expect("isolated multi-aggregate application starts");
    let points = within(app.entity(Points.family(protocol("points"))))
        .await
        .expect("isolated multi-aggregate application starts");
    let app = within(app.ready())
        .await
        .expect("isolated multi-aggregate application starts");

    let alice_wallet = wallets.get("alice");
    let alice_points = points.get("alice");
    assert_eq!(
        within(alice_wallet.handle(Deposit(50)))
            .await
            .expect("wallet deposit"),
        Decision::Changed(Balance(50))
    );
    assert_eq!(
        within(alice_points.handle(Award(100)))
            .await
            .expect("points award"),
        Decision::Changed(Score(100))
    );
    assert_eq!(
        within(alice_wallet.state()).await.expect("wallet state"),
        Balance(50)
    );
    assert_eq!(
        within(alice_points.state()).await.expect("points state"),
        Score(100)
    );

    for index in 0..40_u64 {
        let holder = format!("resident-{index}");
        let entity = points.get(holder);
        assert_eq!(
            within(entity.handle(Award(1)))
                .await
                .expect("resident beyond standard 32 limit"),
            Decision::Changed(Score(1))
        );
    }

    let report = within(app.shutdown_with_report())
        .await
        .expect("clean multi-aggregate shutdown");
    assert_eq!(report.families().len(), 2);
    assert!(report.families()[0].evidence::<Wallet>().is_some());
    assert!(report.families()[1].evidence::<Points>().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_first_commands_on_a_pristine_stream_open_once_and_all_commit() {
    const CALLERS: usize = 16;
    const TOTAL: u64 = 16;
    let bank = Bank::open(None).await;
    let barrier = Arc::new(Barrier::new(CALLERS));
    let mut tasks = Vec::with_capacity(CALLERS);
    for _ in 0..CALLERS {
        let dana = bank.wallet("dana");
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            dana.handle(Deposit(1)).await
        }));
    }
    for task in tasks {
        let outcome = within(task)
            .await
            .expect("concurrent caller joins")
            .expect("concurrent pristine handle commits without PolicyChanged");
        assert!(matches!(outcome, Decision::Changed(Balance(1..=TOTAL))));
    }
    let expected: Vec<u64> = (1..=TOTAL).collect();
    assert_eq!(bank.versions("dana").await, expected);
    assert_eq!(
        within(bank.wallet("dana").state()).await.expect("state"),
        Balance(TOTAL)
    );
    bank.close().await;
}

#[test]
#[cfg_attr(
    not(feature = "axum"),
    ignore = "these snapshots are recorded with axum enabled (--all-features); without axum rustc prints Json instead of mnesis_store::Json (#779)"
)]
fn aggregates_need_a_store_and_a_registration() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/aggregate_requires_store.rs");
    cases.compile_fail("tests/compile/fail/aggregate_lookup_requires_registration.rs");
}

#[test]
#[cfg_attr(
    not(feature = "axum"),
    ignore = "these snapshots are recorded with axum enabled (--all-features); without axum rustc prints Json instead of mnesis_store::Json (#779)"
)]
fn read_only_entities_have_no_write_or_lifecycle_methods() {
    let cases = trybuild::TestCases::new();
    cases.compile_fail("tests/compile/fail/read_only_entities_cannot_write.rs");
}
