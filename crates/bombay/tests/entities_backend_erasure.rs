//! Red-to-Green adversarial integration suite for `U7-2a`:
//! 1. Zero-infrastructure concrete domain `Entities<A>`, `ReadOnlyEntities<A>`,
//!    `EntityRef<A>`, `ReadOnlyEntityRef<A>`, `EntityError<A>`, and one
//!    registration function across distinct backends, namespaces, and snapshot policies without `A: Clone`
//!    or `A: Debug`.
//! 2. `SharedError` `Law 2` cause conservation (`is`, `downcast_ref`, `Clone`,
//!    `Display`, `Error::source()`) across injected store faults and non-`Clone`
//!    quarantined codec decode errors.
//! 3. Sealed `Mig` (`NoMigration` vs `WithMigration`) typestate on `StoreConfig`
//!    and `EntityRef::quiesce`.
//! 4. One `JobQueue<Q>` handle type from `OpenApp` across
//!    backends and namespaces, with no storage type parameter.
#![cfg(feature = "durable")]

mod application_support;
#[cfg(feature = "remote")]
mod network_support;
#[macro_use]
#[path = "durable_whitebox/delegated_backend.rs"]
mod delegated_backend;

use core::error::Error as CoreError;
use core::fmt;
use core::future::{Future, ready};
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::sync::Arc;

use application_support::within;
use bombay::durable::placement::{
    Assignment, AssignmentRequest, Assignments, Holder, PlacementClaim, PlacementScope,
};
use bombay::durable::{
    Accepted, AdvanceError, AssignedKeys, CommandGeneration, ConfiguredStore, Decision, Enqueued,
    Entities, EntityError, EntityRef, Handled, HostingEpoch, IncompatibleEvent, Namespace,
    NoMigration, OrdinaryCommandId, QuiesceError, ReadOnlyEntities, ReadOnlyEntityRef, Recorded,
    Resolution, SharedError, StoreConfig, Uncertainty, VersionedState, WithMigration,
};
use bombay::entity::{EntityId, EntityRetirementError, Passivation, RetirementMode};
use bombay::placement::{InMemoryPlacementAuthority, StaticMembership};
use bombay::ports::identity::{
    DeploymentId, NodeAid, PrincipalAid, ProtocolName, RuntimeSessionId, TenantId,
};
use bombay::ports::job::{EventOrigin, JobId, JobOrigin, JobPhase, ManualPersistentClock};
use bombay::ports::placement::{MemberEligibility, PlacementRead, SourceFreeze};
use bombay::prelude::*;
use bombay::{ApplicationIdentity, ApplicationStore, HasStore};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{
    InMemoryAllPos, InMemorySnapshotStore, InMemoryStore, InMemoryStoreError,
};
use bombay_durable_drivers::tempdir;
use delegated_backend::OverMemory;
use futures_util::{TryStreamExt, stream};
use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::{
    AppendError, ErrorProvenance, JsonCodec, PendingBatch, RawEventStore, SchemaVersion, Store,
    StoreError, StreamKey, pending_envelope,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

// =============================================================================
// 1. Domain Aggregate (`LedgerAccount` intentionally omits `Clone` and `Debug`)
// =============================================================================

#[derive(Clone, Debug, Deserialize, Serialize, DomainEvent, PartialEq, Eq)]
enum LedgerEvent {
    Credited(u64),
    Debited(u64),
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct LedgerBalance {
    total: u64,
    movements: u64,
}

impl AggregateState for LedgerBalance {
    type Event = LedgerEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, event: &LedgerEvent) -> Self {
        match event {
            LedgerEvent::Credited(amount) => Self {
                total: self.total.saturating_add(*amount),
                movements: self.movements.saturating_add(1),
            },
            LedgerEvent::Debited(amount) => Self {
                total: self
                    .total
                    .checked_sub(*amount)
                    .expect("validated debit never underflows balance"),
                movements: self.movements.saturating_add(1),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("debit of {requested} exceeds available ledger balance {available}")]
struct InsufficientFunds {
    available: u64,
    requested: u64,
}

/// Marker aggregate intentionally does NOT implement `Clone` or `Debug`, proving
/// `Entities<LedgerAccount>`, `EntityRef<LedgerAccount>`, and
/// `EntityError<LedgerAccount>` impose zero false `A: Clone` / `A: Debug` bounds.
#[mnesis::aggregate(state = LedgerBalance, error = InsufficientFunds, id = String)]
struct LedgerAccount;

#[derive(Clone, Copy, Debug)]
struct Credit(u64);

#[derive(Clone, Copy, Debug)]
struct Debit(u64);

impl Handle<Credit> for LedgerAccount {
    fn handle(
        _: &LedgerBalance,
        Credit(amount): Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientFunds> {
        if amount == 0 {
            return Ok(None);
        }
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<Debit> for LedgerAccount {
    fn handle(
        balance: &LedgerBalance,
        Debit(requested): Debit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientFunds> {
        if requested == 0 {
            return Ok(None);
        }
        if requested > balance.total {
            return Err(InsufficientFunds {
                available: balance.total,
                requested,
            });
        }
        Ok(Some(Events::new(LedgerEvent::Debited(requested))))
    }
}

const fn assert_clone_and_debug<T: Clone + fmt::Debug + Send + Sync + 'static>() {}
const fn assert_debug_and_error<T: fmt::Debug + CoreError + Send + Sync + 'static>() {}

#[derive(Clone, Debug)]
struct IdempotentCredit {
    account_id: String,
    command_id: OrdinaryCommandId,
    payload: Vec<u8>,
    amount: u64,
}

#[derive(Clone, Debug)]
struct RecoveryQuery {
    account_id: String,
    command_id: OrdinaryCommandId,
    payload: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
struct WindowAdvance {
    issued: CommandGeneration,
    expired: Option<CommandGeneration>,
}

/// Deriving `Clone` and `Debug` on a concrete non-generic struct holding
/// `EntityRef<LedgerAccount>` and `ReadOnlyEntityRef<LedgerAccount>` proves neither
/// handle requires `LedgerAccount: Clone` or `LedgerAccount: Debug`.
#[derive(Clone, Debug)]
struct AccountHandles {
    writer: EntityRef<LedgerAccount>,
    reader: ReadOnlyEntityRef<LedgerAccount>,
}

/// Concrete non-generic domain actor holding infrastructure-free `Entities<LedgerAccount>`
/// and `ReadOnlyEntities<LedgerAccount>` fields (`U7-2a`).
#[derive(Clone, Debug)]
struct AccountClerk {
    accounts: Entities<LedgerAccount>,
    observer: ReadOnlyEntities<LedgerAccount>,
}

#[bombay::actor]
impl AccountClerk {
    async fn credit(
        &self,
        account_id: String,
        amount: u64,
    ) -> Result<Decision<LedgerBalance, InsufficientFunds>, EntityError<LedgerAccount>> {
        self.accounts.get(account_id).handle(Credit(amount)).await
    }

    async fn debit(
        &self,
        account_id: String,
        amount: u64,
    ) -> Result<Decision<LedgerBalance, InsufficientFunds>, EntityError<LedgerAccount>> {
        self.accounts.get(account_id).handle(Debit(amount)).await
    }

    async fn issue_id(
        &self,
        account_id: String,
    ) -> Result<OrdinaryCommandId, EntityError<LedgerAccount>> {
        self.accounts.get(account_id).issue_command_id().await
    }

    async fn credit_with_id(
        &self,
        submission: IdempotentCredit,
    ) -> Result<Handled<LedgerBalance, InsufficientFunds>, EntityError<LedgerAccount>> {
        self.accounts
            .get(submission.account_id)
            .handle_with_id(
                submission.command_id,
                &submission.payload,
                Credit(submission.amount),
            )
            .await
    }

    async fn recover_command(
        &self,
        query: RecoveryQuery,
    ) -> Result<Option<Recorded>, EntityError<LedgerAccount>> {
        self.accounts
            .get(query.account_id)
            .recover(query.command_id, &query.payload)
            .await
    }

    async fn observe_state(
        &self,
        account_id: String,
    ) -> Result<LedgerBalance, EntityError<LedgerAccount>> {
        self.observer.get(account_id).state().await
    }

    async fn observe_read(
        &self,
        account_id: String,
    ) -> Result<VersionedState<LedgerBalance>, EntityError<LedgerAccount>> {
        self.observer.get(account_id).read().await
    }

    async fn observe_version(
        &self,
        account_id: String,
    ) -> Result<Option<Version>, EntityError<LedgerAccount>> {
        self.observer.get(account_id).version().await
    }

    async fn observe_epoch(
        &self,
        account_id: String,
    ) -> Result<Option<HostingEpoch>, EntityError<LedgerAccount>> {
        self.observer.get(account_id).hosting_epoch().await
    }

    async fn writer_read(
        &self,
        account_id: String,
    ) -> Result<VersionedState<LedgerBalance>, EntityError<LedgerAccount>> {
        self.accounts.get(account_id).read().await
    }

    async fn advance_account_window(
        &self,
        account_id: String,
        window: WindowAdvance,
    ) -> Result<(), EntityError<LedgerAccount>> {
        self.accounts
            .get(account_id)
            .advance_window(window.issued, window.expired)
            .await
    }

    fn passivate_via_ref(&self, account_id: String) -> Passivation {
        self.accounts.get(account_id).passivate()
    }

    fn passivate_via_family(&self, account_id: String) -> Passivation {
        self.accounts.passivate(&account_id)
    }

    async fn retire_via_ref(
        &self,
        account_id: String,
    ) -> Result<RetirementMode, EntityRetirementError> {
        self.accounts.get(account_id).retire().await
    }

    async fn retire_via_family(
        &self,
        account_id: String,
    ) -> Result<RetirementMode, EntityRetirementError> {
        self.accounts.retire(&account_id).await
    }

    fn handles(&self, account_id: String) -> AccountHandles {
        AccountHandles {
            writer: self.accounts.get(account_id.clone()),
            reader: self.observer.get(account_id),
        }
    }
}

/// Register the clerk of `accounts` on any application, whatever store it has and however
/// it hosts the aggregate.
async fn host_clerk<Store, Identity>(
    app: &mut OpenApp<Store, Identity>,
    accounts: &Entities<LedgerAccount>,
) -> Result<ActorRef<AccountClerk>, StartupError>
where
    Store: ApplicationStore,
    Identity: ApplicationIdentity,
{
    app.actor(AccountClerk {
        accounts: accounts.clone(),
        observer: accounts.read_only(),
    })
    .await
}

/// Handles of the aggregate and the clerk [`host_ledger`] registers.
struct HostedLedger {
    accounts: Entities<LedgerAccount>,
    clerk: ActorRef<AccountClerk>,
}

/// Register both `LedgerAccount` and its clerk on an application over any backend.
async fn host_ledger<Backend, Identity>(
    app: &mut OpenApp<HasStore<ConfiguredStore<Backend>>, Identity>,
) -> Result<HostedLedger, StartupError>
where
    Backend: DurableStoreBackend,
    Identity: ApplicationIdentity,
{
    let accounts = app.entity(LedgerAccount).await?;
    let clerk = host_clerk(app, &accounts).await?;
    Ok(HostedLedger { accounts, clerk })
}

fn protocol_name(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).expect("valid protocol name")
}

fn ledger_namespace(deployment: &str, tenant: &str, family: &str) -> Namespace {
    Namespace::new(
        DeploymentId::try_from(Box::<str>::from(deployment)).expect("valid deployment"),
        TenantId::try_from(Box::<str>::from(tenant)).expect("valid tenant"),
        protocol_name(family),
        "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .expect("valid controller aid"),
    )
}

fn command_generation(value: u64) -> CommandGeneration {
    CommandGeneration::new(NonZeroU64::new(value).expect("non-zero generation"))
}

async fn verify_clerk_operations(clerk: &ActorRef<AccountClerk>, account_prefix: &str) {
    let account_id = format!("{account_prefix}-primary");
    verify_clerk_pristine_and_credit(clerk, &account_id).await;
    verify_clerk_idempotency_and_recovery(clerk, &account_id).await;
    verify_clerk_reads(clerk, &account_id).await;
    verify_clerk_window_advance(clerk, &account_id).await;
    verify_clerk_passivation_and_retirement(clerk, account_prefix, &account_id).await;
}

async fn verify_clerk_pristine_and_credit(clerk: &ActorRef<AccountClerk>, account_id: &str) {
    let handles = within(clerk.handles(account_id.to_owned()))
        .await
        .expect("clerk returns handles");
    let cloned_handles = handles.clone();
    assert_ne!(format!("{cloned_handles:?}"), "");
    assert_ne!(format!("{:?}", cloned_handles.reader), "");
    assert_ne!(format!("{:?}", cloned_handles.writer.read_only()), "");

    assert_eq!(
        within(clerk.observe_version(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("pristine version"),
        None
    );
    assert_eq!(
        within(clerk.observe_epoch(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("pristine epoch"),
        None
    );

    assert_eq!(
        within(clerk.credit(account_id.to_owned(), 50))
            .await
            .expect("clerk call")
            .expect("credit 50"),
        Decision::Changed(LedgerBalance {
            total: 50,
            movements: 1,
        })
    );
    assert_eq!(
        within(clerk.debit(account_id.to_owned(), 80))
            .await
            .expect("clerk call")
            .expect("over-debit is domain rejection"),
        Decision::Rejected(InsufficientFunds {
            available: 50,
            requested: 80,
        })
    );
}

async fn verify_clerk_idempotency_and_recovery(clerk: &ActorRef<AccountClerk>, account_id: &str) {
    let first_id = within(clerk.issue_id(account_id.to_owned()))
        .await
        .expect("clerk call")
        .expect("issue id in generation 1");
    assert_eq!(first_id.get().generation(), command_generation(1));

    let payload = b"idempotent-credit-25".to_vec();
    let committed = within(clerk.credit_with_id(IdempotentCredit {
        account_id: account_id.to_owned(),
        command_id: first_id,
        payload: payload.clone(),
        amount: 25,
    }))
    .await
    .expect("clerk call")
    .expect("first idempotent credit");
    assert_eq!(
        committed,
        Handled::Decided(Decision::Changed(LedgerBalance {
            total: 75,
            movements: 2,
        }))
    );

    let deduplicated = within(clerk.credit_with_id(IdempotentCredit {
        account_id: account_id.to_owned(),
        command_id: first_id,
        payload: payload.clone(),
        amount: 25,
    }))
    .await
    .expect("clerk call")
    .expect("duplicate idempotent credit");
    assert_eq!(
        deduplicated,
        Handled::Recorded(Recorded {
            accepted: Accepted::Changed(()),
            version: Version::new(2),
        })
    );

    let recovered = within(clerk.recover_command(RecoveryQuery {
        account_id: account_id.to_owned(),
        command_id: first_id,
        payload,
    }))
    .await
    .expect("clerk call")
    .expect("recover committed command");
    assert_eq!(
        recovered,
        Some(Recorded {
            accepted: Accepted::Changed(()),
            version: Version::new(2),
        })
    );
}

async fn verify_clerk_reads(clerk: &ActorRef<AccountClerk>, account_id: &str) {
    assert_eq!(
        within(clerk.debit(account_id.to_owned(), 15))
            .await
            .expect("clerk call")
            .expect("debit 15"),
        Decision::Changed(LedgerBalance {
            total: 60,
            movements: 3,
        })
    );

    let active_epoch = within(clerk.observe_epoch(account_id.to_owned()))
        .await
        .expect("clerk call")
        .expect("warm epoch");
    assert_eq!(active_epoch, Some(HostingEpoch::new(NonZeroU64::MIN)));

    let expected_read = VersionedState {
        state: LedgerBalance {
            total: 60,
            movements: 3,
        },
        version: Version::new(3),
    };
    assert_eq!(
        within(clerk.observe_state(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("observe state"),
        expected_read.state
    );
    assert_eq!(
        within(clerk.observe_read(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("observe read"),
        expected_read
    );
    assert_eq!(
        within(clerk.writer_read(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("writer read"),
        expected_read
    );
    assert_eq!(
        within(clerk.observe_version(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("observe version"),
        Version::new(3)
    );
}

async fn verify_clerk_window_advance(clerk: &ActorRef<AccountClerk>, account_id: &str) {
    within(clerk.advance_account_window(
        account_id.to_owned(),
        WindowAdvance {
            issued: command_generation(2),
            expired: Some(command_generation(1)),
        },
    ))
    .await
    .expect("clerk call")
    .expect("advance window to generation 2");

    let second_gen_id = within(clerk.issue_id(account_id.to_owned()))
        .await
        .expect("clerk call")
        .expect("issue id in generation 2");
    assert_eq!(second_gen_id.get().generation(), command_generation(2));

    let regressed_window = within(clerk.advance_account_window(
        account_id.to_owned(),
        WindowAdvance {
            issued: command_generation(1),
            expired: None,
        },
    ))
    .await
    .expect("clerk call")
    .expect_err("regressed command generation must be refused");
    assert!(
        matches!(
            regressed_window,
            EntityError::Advance(AdvanceError::Invalid(_))
        ),
        "expected AdvanceError::Invalid, got {regressed_window:?}"
    );
    assert_ne!(format!("{regressed_window:?}"), "");
}

async fn verify_clerk_passivation_and_retirement(
    clerk: &ActorRef<AccountClerk>,
    account_prefix: &str,
    account_id: &str,
) {
    let expected_read = VersionedState {
        state: LedgerBalance {
            total: 60,
            movements: 3,
        },
        version: Version::new(3),
    };

    // Exercise `passivate` via `EntityRef` and `retire` on a freshly active entity so
    // retirement deterministically retires an active slot (or observes idle passivation).
    let _passivated_ref = within(clerk.passivate_via_ref(account_id.to_owned()))
        .await
        .expect("passivate via ref");
    let ref_retire = within(clerk.retire_via_ref(account_id.to_owned()))
        .await
        .expect("clerk call");
    assert!(
        matches!(ref_retire, Ok(_) | Err(EntityRetirementError::NotActive)),
        "expected clean retirement or completed passivation, got {ref_retire:?}"
    );
    assert_eq!(
        within(clerk.observe_epoch(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("cold epoch after retire"),
        None
    );
    assert_eq!(
        within(clerk.observe_read(account_id.to_owned()))
            .await
            .expect("clerk call")
            .expect("cold read after retire"),
        expected_read
    );

    let secondary_id = format!("{account_prefix}-secondary");
    assert_eq!(
        within(clerk.credit(secondary_id.clone(), 12))
            .await
            .expect("clerk call")
            .expect("credit secondary"),
        Decision::Changed(LedgerBalance {
            total: 12,
            movements: 1,
        })
    );
    let _retired_family = within(clerk.retire_via_family(secondary_id.clone()))
        .await
        .expect("clerk call")
        .expect("retire active secondary via family");
    let _passivated_family = within(clerk.passivate_via_family(secondary_id.clone()))
        .await
        .expect("passivate via family");
    assert_eq!(
        within(clerk.observe_state(secondary_id))
            .await
            .expect("clerk call")
            .expect("secondary state after family retire"),
        LedgerBalance {
            total: 12,
            movements: 1,
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(
    clippy::too_many_lines,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn one_registration_function_and_clerk_run_unchanged_across_backends_namespaces_and_snapshots()
 {
    const {
        assert!(core::mem::size_of::<EntityError<LedgerAccount>>() <= 64);
    }
    assert_clone_and_debug::<Entities<LedgerAccount>>();
    assert_clone_and_debug::<ReadOnlyEntities<LedgerAccount>>();
    assert_clone_and_debug::<EntityRef<LedgerAccount>>();
    assert_clone_and_debug::<ReadOnlyEntityRef<LedgerAccount>>();
    assert_debug_and_error::<EntityError<LedgerAccount>>();

    // Configuration A: raw `InMemoryStore::new()`, default `JsonCodec`, `NoSnapshots`,
    // `host_clerk` called after `.entity(LedgerAccount)`.
    let mut raw_app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("raw in-memory app starts");
    let raw_accounts = within(raw_app.entity(LedgerAccount))
        .await
        .expect("raw in-memory app starts");
    let raw_clerk = within(host_clerk(&mut raw_app, &raw_accounts))
        .await
        .expect("raw in-memory app starts");
    let raw_app = within(raw_app.ready())
        .await
        .expect("raw in-memory app starts");
    verify_clerk_operations(&raw_clerk, "raw-mem").await;
    within(raw_app.shutdown())
        .await
        .expect("raw in-memory app retires");

    // Configuration B: namespaced `StoreConfig` + `.snapshot_every(2)` (`BackendSnapshots`),
    // calling the EXACT SAME `host_clerk`.
    let namespaced_config = StoreConfig::new(Store::new(InMemoryStore::new()))
        .namespace(ledger_namespace("prod", "acme", "ledger"));
    let mut snapshotted_app = within(App::begin().store(namespaced_config).open())
        .await
        .expect("namespaced snapshotted app starts");
    let snapshotted_accounts = within(
        snapshotted_app.entity(
            LedgerAccount
                .hosting()
                .snapshot_every(NonZeroU64::new(2).expect("cadence")),
        ),
    )
    .await
    .expect("namespaced snapshotted app starts");
    let snapshotted_clerk = within(host_clerk(&mut snapshotted_app, &snapshotted_accounts))
        .await
        .expect("namespaced snapshotted app starts");
    let snapshotted_app = within(snapshotted_app.ready())
        .await
        .expect("namespaced snapshotted app starts");
    verify_clerk_operations(&snapshotted_clerk, "ns-backend-snap").await;
    within(snapshotted_app.shutdown())
        .await
        .expect("namespaced snapshotted app retires");

    // Configuration C: custom snapshot store `.snapshot_every_with(...)` (`CustomSnapshots`)
    // plus an `AccountClerk` built from the handle in place.
    let mut custom_snap_app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("custom snapshot app starts");
    let ledger_accounts = within(custom_snap_app.entity(
        LedgerAccount.hosting().snapshot_every_with(
            NonZeroU64::new(2).expect("cadence"),
            InMemorySnapshotStore::<LedgerBalance, Version>::new(),
        ),
    ))
    .await
    .expect("custom snapshot app starts");
    let custom_clerk = within(custom_snap_app.actor(AccountClerk {
        accounts: ledger_accounts.clone(),
        observer: ledger_accounts.read_only(),
    }))
    .await
    .expect("custom snapshot app starts");
    let custom_snap_app = within(custom_snap_app.ready())
        .await
        .expect("custom snapshot app starts");
    verify_clerk_operations(&custom_clerk, "custom-snap").await;
    within(custom_snap_app.shutdown())
        .await
        .expect("custom snapshot app retires");

    // Configuration D: self-contained `host_ledger` (registering BOTH `LedgerAccount`
    // and `AccountClerk`) called across raw `InMemoryStore` AND namespaced `FjallStore`.
    let mut full_mem_app = within(App::begin().store(InMemoryStore::new()).open())
        .await
        .expect("full subsystem on InMemoryStore starts");
    let full_mem = within(host_ledger(&mut full_mem_app))
        .await
        .expect("full subsystem on InMemoryStore starts");
    let full_mem_app = within(full_mem_app.ready())
        .await
        .expect("full subsystem on InMemoryStore starts");
    verify_clerk_operations(&full_mem.clerk, "full-mem").await;
    within(full_mem_app.shutdown())
        .await
        .expect("full in-memory app retires");

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    let fjall_config =
        StoreConfig::new(Store::new(fjall)).namespace(ledger_namespace("prod", "acme", "fjall"));
    let mut full_fjall_app = within(App::begin().store(fjall_config).open())
        .await
        .expect("full subsystem on FjallStore starts");
    let full_fjall = within(host_ledger(&mut full_fjall_app))
        .await
        .expect("full subsystem on FjallStore starts");
    let full_fjall_app = within(full_fjall_app.ready())
        .await
        .expect("full subsystem on FjallStore starts");
    verify_clerk_operations(&full_fjall.clerk, "full-fjall").await;
    within(full_fjall_app.shutdown())
        .await
        .expect("full fjall app retires");
}

// =============================================================================
// 2. `SharedError` Cause Preservation & Typed Downcasting (`Law 2`)
// =============================================================================

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("disk sector {sector} checksum mismatch")]
struct DiskSectorFault {
    sector: u64,
}

#[derive(Debug, thiserror::Error)]
enum JournalFault {
    #[error("journal commit failed at offset {offset}")]
    SectorWrite {
        offset: u64,
        #[source]
        source: DiskSectorFault,
    },
    #[error("backing in-memory store failed: {0}")]
    Backing(#[from] InMemoryStoreError),
}

impl StoreError for JournalFault {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::SectorWrite { .. } => ErrorProvenance::Store,
            Self::Backing(cause) => cause.provenance(),
        }
    }
}

struct FaultInjectingStore {
    inner: Store<InMemoryStore>,
    fail_commits: Arc<AtomicBool>,
}

impl FaultInjectingStore {
    fn new(fail_commits: Arc<AtomicBool>) -> Self {
        Self {
            inner: Store::new(InMemoryStore::new()),
            fail_commits,
        }
    }

    const fn injected_fault() -> JournalFault {
        JournalFault::SectorWrite {
            offset: 77,
            source: DiskSectorFault { sector: 42 },
        }
    }
}

fn lift_append_fault(error: AppendError<InMemoryStoreError>) -> AppendError<JournalFault> {
    match error {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(cause) => AppendError::NotApplied(JournalFault::Backing(cause)),
        AppendError::Store(cause) => AppendError::Store(JournalFault::Backing(cause)),
        _ => panic!("unexpected append error variant from pinned InMemoryStore"),
    }
}

fn lift_inbox_fault(error: InboxError<InMemoryStoreError>) -> InboxError<JournalFault> {
    match error {
        InboxError::NotApplied(cause) => InboxError::NotApplied(JournalFault::Backing(cause)),
        InboxError::Store(cause) => InboxError::Store(JournalFault::Backing(cause)),
        _ => panic!("unexpected inbox error variant from pinned InMemoryStore"),
    }
}

impl OverMemory for FaultInjectingStore {
    fn memory(&self) -> &InMemoryStore {
        self.inner.raw()
    }
}

delegate_durable_backend!(FaultInjectingStore);

impl RawEventStore for FaultInjectingStore {
    type Error = JournalFault;
    type Stream = stream::MapErr<
        <InMemoryStore as RawEventStore>::Stream,
        fn(InMemoryStoreError) -> JournalFault,
    >;
    type AllStream = stream::MapErr<
        <InMemoryStore as RawEventStore>::AllStream,
        fn(InMemoryStoreError) -> JournalFault,
    >;
    type AllPosition = InMemoryAllPos;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<InMemoryAllPos, AppendError<JournalFault>> {
        self.inner
            .append(id, expected_version, batch)
            .await
            .map_err(lift_append_fault)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, JournalFault> {
        let events = self.inner.raw().read_stream(id, from).await?;
        Ok(events.map_err(JournalFault::Backing as fn(InMemoryStoreError) -> JournalFault))
    }

    async fn read_all(
        &self,
        from: Option<InMemoryAllPos>,
    ) -> Result<Self::AllStream, JournalFault> {
        let events = self.inner.raw().read_all(from).await?;
        Ok(events.map_err(JournalFault::Backing as fn(InMemoryStoreError) -> JournalFault))
    }
}

impl CommandInbox for FaultInjectingStore {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<JournalFault>> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(lift_inbox_fault)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<InMemoryAllPos>, InboxError<JournalFault>> {
        self.inner
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(lift_inbox_fault)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<JournalFault>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(lift_append_fault)
    }
}

impl PolicyInbox for FaultInjectingStore {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<InMemoryAllPos>, InboxError<JournalFault>> {
        self.inner
            .raw()
            .read_policy(stream, key)
            .await
            .map_err(lift_inbox_fault)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<JournalFault>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(lift_inbox_fault)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<InMemoryAllPos>, AppendError<JournalFault>> {
        if self.fail_commits.load(Ordering::Acquire) {
            return Err(AppendError::Store(Self::injected_fault()));
        }
        self.inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(lift_append_fault)
    }
}

fn assert_shared_journal_fault(shared: &SharedError) {
    assert!(shared.is::<JournalFault>());
    assert!(!shared.is::<InMemoryStoreError>());
    assert!(matches!(
        shared.downcast_ref::<JournalFault>(),
        Some(JournalFault::SectorWrite {
            offset: 77,
            source: DiskSectorFault { sector: 42 },
        })
    ));
    assert!(shared.downcast_ref::<InMemoryStoreError>().is_none());
    assert_eq!(shared.to_string(), "journal commit failed at offset 77");
    let inner_source = CoreError::source(shared)
        .expect("SharedError::source() delegates to inner concrete error's source()");
    assert_eq!(
        inner_source.downcast_ref::<DiskSectorFault>(),
        Some(&DiskSectorFault { sector: 42 })
    );
}

#[tokio::test]
async fn shared_error_conserves_typed_store_and_decode_causes_across_clones() {
    let fail_commits = Arc::new(AtomicBool::new(true));
    let mut app = within(
        App::begin()
            .store(FaultInjectingStore::new(Arc::clone(&fail_commits)))
            .open(),
    )
    .await
    .expect("fault-injecting app starts");
    let HostedLedger { clerk, .. } = within(host_ledger(&mut app))
        .await
        .expect("fault-injecting app starts");
    let app = within(app.ready())
        .await
        .expect("fault-injecting app starts");

    let outcome = within(clerk.credit("faulty-acct".to_owned(), 10))
        .await
        .expect("clerk answers with erased EntityError<LedgerAccount>");

    let Err(EntityError::Uncertain {
        command: _,
        cause: Uncertainty::Store(append_err),
    }) = outcome
    else {
        panic!("expected Uncertain store fault carrying SharedError, got {outcome:?}");
    };
    let AppendError::Store(shared) = *append_err else {
        panic!("expected AppendError::Store carrying SharedError, got {append_err:?}");
    };

    assert_shared_journal_fault(&shared);
    let cloned = shared.clone();
    assert_shared_journal_fault(&cloned);

    within(app.shutdown())
        .await
        .expect("fault-injecting app retires");

    // Also prove non-`Clone` codec decode errors (`serde_json::Error`) wrap into
    // `Quarantined(Arc<Quarantine<IncompatibleEvent<SharedError>>>)` at origin and
    // preserve `is`, `downcast_ref`, `Display`, and `Clone`.
    let raw_store = Store::new(InMemoryStore::new());
    let corrupt_stream = StreamKey::from_slice(b"corrupt-ledger");
    let bad_envelope = pending_envelope(Version::INITIAL)
        .event_type("LedgerEvent")
        .payload(Bytes::from_static(b"{malformed-json"))
        .schema_version(SchemaVersion::INITIAL)
        .build()
        .expect("valid pending envelope frame");
    let _pos = raw_store
        .raw()
        .append(
            &corrupt_stream,
            None,
            PendingBatch::from_parts(&bad_envelope, &[]),
        )
        .await
        .expect("append corrupt json payload");

    let mut quarantine_app = within(App::begin().store(raw_store).open())
        .await
        .expect("quarantine app starts");
    let HostedLedger { accounts, .. } = within(host_ledger(&mut quarantine_app))
        .await
        .expect("quarantine app starts");
    let quarantine_app = within(quarantine_app.ready())
        .await
        .expect("quarantine app starts");
    let corrupt_read = within(accounts.read_only().get("corrupt-ledger").state()).await;
    let Err(EntityError::Store(resolution)) = corrupt_read else {
        panic!("expected quarantined store resolution, got {corrupt_read:?}");
    };
    let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
        panic!(
            "expected Resolution::Quarantined, got {:?}",
            EntityError::<LedgerAccount>::Store(resolution)
        );
    };
    let IncompatibleEvent::Decode(decode_shared) = quarantine.cause() else {
        panic!(
            "expected IncompatibleEvent::Decode, got {:?}",
            quarantine.cause()
        );
    };
    assert!(decode_shared.is::<serde_json::Error>());
    assert!(!decode_shared.is::<JournalFault>());
    assert!(decode_shared.downcast_ref::<serde_json::Error>().is_some());
    let cloned_decode = decode_shared.clone();
    assert!(cloned_decode.is::<serde_json::Error>());
    assert!(cloned_decode.downcast_ref::<serde_json::Error>().is_some());
    assert_eq!(cloned_decode.to_string(), decode_shared.to_string());

    within(quarantine_app.shutdown())
        .await
        .expect("quarantine app retires");
}

// =============================================================================
// 3. Sealed `Mig` (`NoMigration` vs `WithMigration`) Typestate & `quiesce`
// =============================================================================

/// An `Assignments`-only authority that intentionally does NOT implement
/// `PlacementAuthorityPort` or `MigrationAuthorityPort`, proving `StoreConfig::assigned`
/// defaults to `NoMigration` without requiring `MigrationAuthorityPort`.
#[derive(Clone)]
struct AssignmentsOnlyAuthority;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("assignments-only test double")]
struct AssignmentsOnlyRefusal;

impl Assignments<String> for AssignmentsOnlyAuthority {
    type Error = AssignmentsOnlyRefusal;

    fn reserve(
        &self,
        _request: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        ready(Err(AssignmentsOnlyRefusal))
    }

    fn observe(
        &self,
        _claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        ready(Err(AssignmentsOnlyRefusal))
    }

    fn confirm(
        &self,
        _assignment: Assignment,
        _epoch: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        ready(Err(AssignmentsOnlyRefusal))
    }
}

fn fixture_holder(node_aid: &str, session: &str) -> Holder {
    Holder {
        node: node_aid.parse::<NodeAid>().expect("valid node aid"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session))
            .expect("valid runtime session"),
    }
}

fn sample_freeze(ns: &Namespace, entity_id: &str) -> SourceFreeze {
    let scope: PlacementScope = ns
        .placement(&bombay::entity::EntityId::new(entity_id.to_owned()))
        .expect("valid placement scope");
    let source_claim = PlacementClaim {
        scope,
        holder: fixture_holder(
            "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "source-session",
        ),
        epoch: HostingEpoch::new(NonZeroU64::MIN),
    };
    let target_holder = fixture_holder(
        "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "target-session",
    );
    SourceFreeze::new(
        NonZeroU64::new(1).expect("attempt 1"),
        source_claim,
        target_holder,
    )
    .expect("distinct source and target holders")
}

#[tokio::test]
async fn mig_typestate_selects_migration_unsupported_vs_migration_quiesce() {
    let ns = ledger_namespace("mig-dep", "tenant-a", "ledger");
    let freeze = sample_freeze(&ns, "acct-1");

    // 3A: `assigned(...)` over an `Assignments`-only authority (no `MigrationAuthorityPort`)
    // compiles under default `NoMigration` and returns `Err(QuiesceError::MigrationUnsupported)`.
    let assignments_only_cfg = StoreConfig::new(Store::new(InMemoryStore::new())).assigned(
        ns.clone(),
        AssignmentsOnlyAuthority,
        AssignedKeys::Shared,
    );
    let mut assignments_only_app = within(App::begin().store(assignments_only_cfg).open())
        .await
        .expect("assignments-only app starts");
    let ledger_accounts = within(assignments_only_app.entity(LedgerAccount))
        .await
        .expect("assignments-only app starts");
    let assignments_only_app = within(assignments_only_app.ready())
        .await
        .expect("assignments-only app starts");
    let unsupported_only = within(ledger_accounts.get("acct-1").quiesce(&freeze)).await;
    assert!(
        matches!(unsupported_only, Err(QuiesceError::MigrationUnsupported)),
        "expected MigrationUnsupported on Assignments-only store, got {unsupported_only:?}"
    );
    within(assignments_only_app.shutdown())
        .await
        .expect("assignments-only app retires");

    // 3B: `assigned(...)` over `InMemoryPlacementAuthority` (which DOES implement
    // `MigrationAuthorityPort`) WITHOUT `.with_migration()` still carries `NoMigration`
    // and statically dispatches to `Err(QuiesceError::MigrationUnsupported)`.
    let membership = StaticMembership::standard();
    membership
        .set_node_member(
            ns.deployment().clone(),
            "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                .parse()
                .expect("valid source node"),
            MemberEligibility::Eligible,
        )
        .expect("admit source node");
    let authority = InMemoryPlacementAuthority::standard(membership);

    let no_mig_cfg: StoreConfig<InMemoryStore, JsonCodec, InMemoryPlacementAuthority, NoMigration> =
        StoreConfig::new(Store::new(InMemoryStore::new())).assigned(
            ns.clone(),
            authority.clone(),
            AssignedKeys::Shared,
        );
    let mut no_mig_app = within(App::begin().store(no_mig_cfg).open())
        .await
        .expect("no-migration app starts");
    let ledger_accounts = within(no_mig_app.entity(LedgerAccount))
        .await
        .expect("no-migration app starts");
    let no_mig_app = within(no_mig_app.ready())
        .await
        .expect("no-migration app starts");
    let unsupported_err = within(ledger_accounts.get("acct-1").quiesce(&freeze)).await;
    assert!(
        matches!(unsupported_err, Err(QuiesceError::MigrationUnsupported)),
        "expected MigrationUnsupported without .with_migration(), got {unsupported_err:?}"
    );
    within(no_mig_app.shutdown())
        .await
        .expect("no-migration app retires");

    // 3C: `.with_migration()` transitions `StoreConfig` to `WithMigration`, threads through
    // `IntoEventStore` -> `App::store`, and dispatches into `migration::quiesce` (returning
    // `NotSource` rather than `MigrationUnsupported` when the app has no host identity).
    let with_mig_cfg: StoreConfig<
        InMemoryStore,
        JsonCodec,
        InMemoryPlacementAuthority,
        WithMigration,
    > = StoreConfig::new(Store::new(InMemoryStore::new()))
        .assigned(ns, authority, AssignedKeys::Shared)
        .with_migration();
    let mut with_mig_app = within(App::begin().store(with_mig_cfg).open())
        .await
        .expect("with-migration app starts");
    let ledger_accounts = within(with_mig_app.entity(LedgerAccount))
        .await
        .expect("with-migration app starts");
    let with_mig_app = within(with_mig_app.ready())
        .await
        .expect("with-migration app starts");
    let reached_migration = within(ledger_accounts.get("acct-1").quiesce(&freeze)).await;
    assert!(
        matches!(reached_migration, Err(QuiesceError::NotSource)),
        "expected WithMigration to reach migration::quiesce (NotSource without host identity), got {reached_migration:?}"
    );
    within(with_mig_app.shutdown())
        .await
        .expect("with-migration app retires");
}

#[cfg(feature = "remote")]
mod live_migration_quiescence {
    use core::num::NonZeroU64;

    use bombay::durable::{AssignedKeys, QuiesceError, StoreConfig};
    use bombay::entity::EntityId;
    use bombay::placement::{InMemoryPlacementAuthority, StaticMembership};
    use bombay::ports::placement::{
        Holder, MemberEligibility, MigrationAuthorityPort, PlacementAuthorityPort, QuiescedImage,
        RuntimeSessionId, SourceFreeze, StreamVersion,
    };
    use bombay::prelude::*;
    use bombay::remote::{Network, NodeAid};
    use bombay::testing::SimulatedMeshIdentity;
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis_store::Store;

    use super::application_support::within;
    use super::network_support::network::endpoints;
    use super::network_support::network::reserve_localhost_addresses;
    use super::{Credit, LedgerAccount, ledger_namespace};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn with_migration_executes_not_frozen_and_full_quiesced_image_on_live_source() {
        let [host_addr] = reserve_localhost_addresses::<1>();
        let host_aid: NodeAid = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid host aid");
        let target_aid: NodeAid = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid target aid");
        let ns = ledger_namespace("mig-live", "tenant-live", "ledger");

        let membership = StaticMembership::standard();
        membership
            .set_node_member(
                ns.deployment().clone(),
                host_aid.clone(),
                MemberEligibility::Eligible,
            )
            .expect("admit source node");
        membership
            .set_node_member(
                ns.deployment().clone(),
                target_aid.clone(),
                MemberEligibility::Eligible,
            )
            .expect("admit target node");
        let authority = InMemoryPlacementAuthority::standard(membership);

        let config = StoreConfig::new(Store::new(InMemoryStore::new()))
            .assigned(ns.clone(), authority.clone(), AssignedKeys::Shared)
            .with_migration();

        let mut app = within(
            App::begin()
                .store(config)
                .test_identity(SimulatedMeshIdentity::new(
                    host_aid,
                    ns.deployment().clone(),
                    Network::peer(Some(endpoints(vec![host_addr])), None),
                    0x5eed,
                ))
                .open(),
        )
        .await
        .expect("live source app starts");
        let ledger_accounts = within(app.entity(LedgerAccount))
            .await
            .expect("live source app starts");
        let app = within(app.ready()).await.expect("live source app starts");

        let entity = ledger_accounts.get("acct-migrating");
        let _first = within(entity.handle(Credit(40))).await.expect("credit 40");
        let _second = within(entity.handle(Credit(15))).await.expect("credit 15");

        let scope = ns
            .placement(&EntityId::new("acct-migrating".to_owned()))
            .expect("placement scope");
        let observed = PlacementAuthorityPort::observe(&authority, &scope)
            .await
            .expect("observe live scope");
        let source_claim = observed.grant().expect("live source lease").claim().clone();
        let freeze = SourceFreeze::new(
            NonZeroU64::new(1).expect("attempt 1"),
            source_claim,
            Holder {
                node: target_aid,
                runtime: RuntimeSessionId::try_from(Box::<str>::from("target-runtime"))
                    .expect("target runtime"),
            },
        )
        .expect("valid freeze");

        // Before `MigrationAuthorityPort::freeze`, `WithMigration` reaches `observe` and returns `NotFrozen`.
        let unfrozen = within(entity.quiesce(&freeze)).await;
        assert!(
            matches!(unfrozen, Err(QuiesceError::NotFrozen)),
            "expected QuiesceError::NotFrozen before freeze is installed, got {unfrozen:?}"
        );

        // Install the freeze and record quiescence at head version 2.
        MigrationAuthorityPort::freeze(&authority, freeze.clone())
            .await
            .expect("install freeze");
        let image = within(entity.quiesce(&freeze))
            .await
            .expect("quiesce records settled stream head");
        assert_eq!(
            image,
            QuiescedImage {
                migration: freeze.id(),
                recovery: StreamVersion::new(2),
            }
        );

        within(app.shutdown())
            .await
            .expect("live source app retires");
    }
}

// =============================================================================
// 4. One `JobQueue` Handle Type Across Backends
// =============================================================================

struct LedgerJobs;

impl JobQueueSchema for LedgerJobs {
    const NAME: &'static str = "ledger-jobs";
    type Payload = LedgerJob;
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
enum LedgerJob {
    AuditCredit { amount: u64 },
    SendStatement(String),
}

/// Asks for one audit of every credit.
struct CreditAudits;

impl JobSource<LedgerJobs> for CreditAudits {
    type Event = LedgerEvent;

    fn changes(
        &self,
        event: &ProjectedEvent<LedgerEvent>,
    ) -> impl IntoIterator<Item = JobChange<LedgerJobs>> {
        match event.event {
            LedgerEvent::Credited(amount) => {
                Some(JobChange::Enqueue(JobDraft::new(LedgerJob::AuditCredit {
                    amount,
                })))
            }
            LedgerEvent::Debited(_) => None,
        }
    }
}

/// One run of a job, as its worker received it.
#[derive(Debug, PartialEq, Eq)]
struct RanJob {
    origin: JobOrigin,
    id: JobId,
    payload: LedgerJob,
}

/// Reports every job it runs to the test.
struct ReportingWorker {
    ran: mpsc::Sender<RanJob>,
}

impl JobWorker<LedgerJobs> for ReportingWorker {
    type Error = mpsc::error::SendError<RanJob>;

    async fn run(&self, attempt: JobAttempt<LedgerJob>) -> Result<JobOutcome, Self::Error> {
        let delivery = attempt.delivery();
        let ran = RanJob {
            origin: delivery.origin().clone(),
            id: *delivery.id(),
            payload: attempt.payload().clone(),
        };
        self.ran.send(ran).await?;
        Ok(JobOutcome::Done)
    }
}

/// Holds the queue handle it was given while the application started.
#[derive(Clone)]
struct StartupQueueProbe {
    queue: JobQueue<LedgerJobs>,
}

#[bombay::actor]
impl StartupQueueProbe {
    async fn schedule_statement(
        &self,
        text: String,
        due: PersistentTimestamp,
    ) -> Result<Enqueued, JobQueueError> {
        self.queue.enqueue(statement(text, due)).await
    }

    async fn phase(&self, job: JobId) -> Result<Option<JobPhase>, JobQueueError> {
        let status = self.queue.status(&job).await?;
        Ok(status.map(|status| status.row().fields().phase.clone()))
    }
}

/// The one monthly statement: a later draft takes the place of an earlier one.
fn statement(text: String, due: PersistentTimestamp) -> JobDraft<LedgerJobs> {
    let slot = UniqueKey::new(b"monthly-statement".as_slice()).expect("a valid unique key");
    JobDraft::new(LedgerJob::SendStatement(text))
        .scheduled(JobSchedule::At(due))
        .unique(slot)
}

/// The job of the credit that is event `version` of `acct-retained`.
fn audit_origin(ns: &Namespace, version: u64) -> JobOrigin {
    let stream = ns.stream(&EntityId::new("acct-retained".to_owned()));
    let version = NonZeroU64::new(version).expect("versions start at one");
    JobOrigin::Event(EventOrigin::new(stream.as_bytes(), version, 0))
}

#[tokio::test]
async fn job_queue_handle_works_across_backends() {
    let ns = ledger_namespace("drivers-dep", "tenant-d", "ledger");
    verify_job_queue_handles(Store::new(InMemoryStore::new()), &ns).await;

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    verify_job_queue_handles(Store::new(fjall), &ns).await;
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn verify_job_queue_handles<Backend: DurableStoreBackend>(
    store: Store<Backend>,
    ns: &Namespace,
) {
    let clock = ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(1_000));
    let due = PersistentTimestamp::from_unix_millis(5_000);
    let (ran, mut runs) = mpsc::channel(8);
    let timings = JobTimings::standard(Duration::from_secs(30)).expect("a whole attempt timeout");
    let mut running = within(
        App::begin()
            .store(StoreConfig::new(store).namespace(ns.clone()))
            .open(),
    )
    .await
    .expect("app with a job queue starts");
    let ledger_accounts = within(running.entity(LedgerAccount))
        .await
        .expect("app with a job queue starts");
    let hosting = JobQueueHosting::<LedgerJobs, _>::new(ReportingWorker { ran }, timings)
        .fed_by(&ledger_accounts, CreditAudits)
        .clock(clock.clock());
    let queue = within(running.job_queue(hosting))
        .await
        .expect("app with a job queue starts");
    let probe = within(running.actor(StartupQueueProbe {
        queue: queue.clone(),
    }))
    .await
    .expect("app with a job queue starts");
    let running = within(running.ready())
        .await
        .expect("app with a job queue starts");
    let entity: EntityRef<LedgerAccount> = ledger_accounts.get("acct-retained");

    credit_and_audit(&entity, &mut runs, ns).await;

    let created = replace_scheduled_statement(&queue, &probe, due).await;

    let now = clock
        .advance(Duration::from_secs(4))
        .expect("the clock moves on");
    assert_eq!(now, due);
    let sent = within(runs.recv()).await.expect("the statement runs");
    assert_eq!(sent.id, created);
    assert_eq!(
        sent.payload,
        LedgerJob::SendStatement("statement-due".to_owned())
    );
    within(async {
        while phase_of(&probe, created).await != Some(JobPhase::Done) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(matches!(
        runs.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    within(running.shutdown())
        .await
        .expect("job queue app retires");
}

/// Each committed credit runs one audit, which names the event it came from.
async fn credit_and_audit(
    entity: &EntityRef<LedgerAccount>,
    runs: &mut mpsc::Receiver<RanJob>,
    ns: &Namespace,
) {
    for (amount, balance) in [
        (
            100,
            LedgerBalance {
                total: 100,
                movements: 1,
            },
        ),
        (
            25,
            LedgerBalance {
                total: 125,
                movements: 2,
            },
        ),
    ] {
        let version = balance.movements;
        let credited = within(entity.handle(Credit(amount)))
            .await
            .expect("commit the credit");
        assert_eq!(credited, Decision::Changed(balance));
        let audited = within(runs.recv()).await.expect("the audit runs");
        assert_eq!(audited.origin, audit_origin(ns, version));
        assert_eq!(audited.payload, LedgerJob::AuditCredit { amount });
    }
}

/// The handle of the running application and the one wired at startup write one queue.
async fn replace_scheduled_statement(
    queue: &JobQueue<LedgerJobs>,
    probe: &ActorRef<StartupQueueProbe>,
    due: PersistentTimestamp,
) -> JobId {
    let first = within(queue.enqueue(statement("draft".to_owned(), due)))
        .await
        .expect("schedule the statement");
    let Enqueued::Created(draft) = first else {
        panic!("expected a new job, got {first:?}");
    };
    let second = within(probe.schedule_statement("statement-due".to_owned(), due))
        .await
        .expect("probe answers")
        .expect("reschedule the statement");
    let Enqueued::Replaced { created, replaced } = second else {
        panic!("expected the draft to be replaced, got {second:?}");
    };
    assert_eq!(replaced, draft);
    assert_eq!(phase_of(probe, draft).await, None);
    assert_eq!(phase_of(probe, created).await, Some(JobPhase::Scheduled));
    created
}

async fn phase_of(probe: &ActorRef<StartupQueueProbe>, job: JobId) -> Option<JobPhase> {
    within(probe.phase(job))
        .await
        .expect("probe answers")
        .expect("read the job")
}
