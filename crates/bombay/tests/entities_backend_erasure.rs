//! Red-to-Green adversarial integration suite for `U7-2a`:
//! 1. Zero-infrastructure concrete domain `Entities<A>`, `ReadOnlyEntities<A>`,
//!    `EntityRef<A>`, `ReadOnlyEntityRef<A>`, `EntityError<A>`, and `AppSubsystem`
//!    across distinct backends, namespaces, and snapshot policies without `A: Clone`
//!    or `A: Debug`.
//! 2. `SharedError` `Law 2` cause conservation (`is`, `downcast_ref`, `Clone`,
//!    `Display`, `Error::source()`) across injected store faults and non-`Clone`
//!    quarantined codec decode errors.
//! 3. Sealed `Mig` (`NoMigration` vs `WithMigration`) typestate on `StoreConfig`
//!    and `EntityRef::quiesce`.
//! 4. Retained-store `outbox_for` and `reminders_for` construction on `StartupContext`
//!    and `RunningApp` after `Entities<A>` erases `<Backend, Codec, Authority, Snap>`.
#![cfg(feature = "durable")]

mod application_support;
#[cfg(feature = "remote")]
mod network_support;

use core::error::Error as CoreError;
use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use application_support::within;
use bombay::behavior::Here;
use bombay::durable::placement::{
    Assignment, AssignmentRequest, Assignments, Holder, PlacementClaim, PlacementScope,
};
use bombay::durable::{
    Accepted, AdvanceError, AssignedKeys, CommandGeneration, Decision, Entities, EntityError,
    EntityRef, Handled, HostingEpoch, IncompatibleEvent, MnesisOutbox, MnesisReminders, Namespace,
    NoMigration, OrdinaryCommandId, OutboxStreamAddressing, QuiesceError, ReadOnlyEntities,
    ReadOnlyEntityRef, Recorded, Resolution, SharedError, StoreConfig, Uncertainty, VersionedState,
    WithMigration,
};
use bombay::entity::{EntityRetirementError, Passivation, RetirementMode};
use bombay::ports::identity::{
    DeploymentId, NodeAid, PrincipalAid, ProtocolName, RuntimeSessionId, TenantId,
};
use bombay::ports::outbox::{
    ExternalEffectContract, OutboxDraft, OutboxPort, OutboxTime, OwnedOutboxRoute,
};
use bombay::ports::placement::{
    InMemoryPlacementAuthority, MemberEligibility, PlacementRead, SourceFreeze, StaticMembership,
};
use bombay::ports::reminder::{PersistentTimestamp, ReminderDraft, ReminderPort, ReminderSchedule};
use bombay::prelude::*;
use bombay::{
    ActorRegistration, AggregateRegistration, AppSubsystem, ApplicationIdentity, DeferredApp,
    HasAggregate, Registration,
};
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{
    InMemoryAllPos, InMemorySnapshotStore, InMemoryStore, InMemoryStoreError,
};
use bombay_durable_drivers::tempdir;
use futures_util::{TryStreamExt, stream};
use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::{
    AppendError, JsonCodec, PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey,
    pending_envelope,
};
use serde::{Deserialize, Serialize};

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

/// Concrete non-generic `AppSubsystem` wiring `AccountClerk` onto any application
/// that registered `LedgerAccount` (whether with `NoSnapshots`, `BackendSnapshots`,
/// or `CustomSnapshots`, and across any backend/namespace/codec/authority).
struct LedgerSubsystem;

impl<Actors, Store, Identity, LedgerIndex> AppSubsystem<Actors, Store, Identity, LedgerIndex>
    for LedgerSubsystem
where
    Actors: Registrations<Identity>,
    Actors::Entries: HasAggregate<LedgerAccount, LedgerIndex>,
    Store: Clone + Send + 'static,
    Identity: ApplicationIdentity,
{
    type Installed = DeferredApp<AccountClerk, ActorRegistration, Actors, Store, Identity>;

    fn install(self, app: App<Actors, Store, Identity>) -> Self::Installed {
        app.actor_with(|ctx| AccountClerk {
            accounts: ctx.entities::<LedgerAccount, LedgerIndex>(),
            observer: ctx.entities::<LedgerAccount, LedgerIndex>().read_only(),
        })
    }
}

/// Self-contained concrete non-generic `AppSubsystem` registering BOTH
/// `LedgerAccount` and `AccountClerk` with zero infrastructure type parameters.
struct FullLedgerSubsystem;

impl<Actors, Store, Identity> AppSubsystem<Actors, Store, Identity> for FullLedgerSubsystem
where
    Actors: Registrations<Identity>,
    Store: Clone + Send + 'static,
    Identity: ApplicationIdentity,
    LedgerAccount: Registration<Store, Identity, AggregateRegistration>,
    (
        <LedgerAccount as Registration<Store, Identity, AggregateRegistration>>::Entry,
        Actors::Entries,
    ): HasAggregate<LedgerAccount, Here>,
{
    type Installed = DeferredApp<
        AccountClerk,
        ActorRegistration,
        (
            <LedgerAccount as Registration<Store, Identity, AggregateRegistration>>::Entry,
            Actors,
        ),
        Store,
        Identity,
    >;

    fn install(self, app: App<Actors, Store, Identity>) -> Self::Installed {
        app.actor(LedgerAccount).actor_with(|ctx| AccountClerk {
            accounts: ctx.entities::<LedgerAccount, Here>(),
            observer: ctx.entities::<LedgerAccount, Here>().read_only(),
        })
    }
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
async fn concrete_subsystem_and_clerk_run_unchanged_across_backends_namespaces_and_snapshots() {
    const {
        assert!(core::mem::size_of::<EntityError<LedgerAccount>>() <= 64);
    }
    assert_clone_and_debug::<Entities<LedgerAccount>>();
    assert_clone_and_debug::<ReadOnlyEntities<LedgerAccount>>();
    assert_clone_and_debug::<EntityRef<LedgerAccount>>();
    assert_clone_and_debug::<ReadOnlyEntityRef<LedgerAccount>>();
    assert_debug_and_error::<EntityError<LedgerAccount>>();

    // Configuration A: raw `InMemoryStore::new()`, default `JsonCodec`, `NoSnapshots`,
    // `LedgerSubsystem` installed after `.actor(LedgerAccount)`.
    let raw_app = within(
        App::new()
            .store(InMemoryStore::new())
            .actor(LedgerAccount)
            .install(LedgerSubsystem)
            .start(),
    )
    .await
    .expect("raw in-memory app starts");
    let raw_clerk: ActorRef<AccountClerk> = raw_app.actor();
    verify_clerk_operations(&raw_clerk, "raw-mem").await;
    within(raw_app.shutdown())
        .await
        .expect("raw in-memory app retires");

    // Configuration B: namespaced `StoreConfig` + `.snapshot_every(2)` (`BackendSnapshots`),
    // installing the EXACT SAME `LedgerSubsystem` and `AccountClerk`.
    let namespaced_config = StoreConfig::new(Store::new(InMemoryStore::new()))
        .namespace(ledger_namespace("prod", "acme", "ledger"));
    let snapshotted_app = within(
        App::new()
            .store(namespaced_config)
            .actor(
                LedgerAccount
                    .hosting()
                    .snapshot_every(NonZeroU64::new(2).expect("cadence")),
            )
            .install(LedgerSubsystem)
            .start(),
    )
    .await
    .expect("namespaced snapshotted app starts");
    let snapshotted_clerk: ActorRef<AccountClerk> = snapshotted_app.actor();
    verify_clerk_operations(&snapshotted_clerk, "ns-backend-snap").await;
    within(snapshotted_app.shutdown())
        .await
        .expect("namespaced snapshotted app retires");

    // Configuration C: custom snapshot store `.snapshot_every_with(...)` (`CustomSnapshots`)
    // plus direct `.actor_with(|ctx| ...)` `_`-inferred wiring.
    let custom_snap_app = within(
        App::new()
            .store(InMemoryStore::new())
            .actor(LedgerAccount.hosting().snapshot_every_with(
                NonZeroU64::new(2).expect("cadence"),
                InMemorySnapshotStore::<LedgerBalance, Version>::new(),
            ))
            .actor_with(|ctx| AccountClerk {
                accounts: ctx.entities::<LedgerAccount, _>(),
                observer: ctx.entities::<LedgerAccount, _>().read_only(),
            })
            .start(),
    )
    .await
    .expect("custom snapshot app starts");
    let custom_clerk: ActorRef<AccountClerk> = custom_snap_app.actor();
    verify_clerk_operations(&custom_clerk, "custom-snap").await;
    within(custom_snap_app.shutdown())
        .await
        .expect("custom snapshot app retires");

    // Configuration D: self-contained `FullLedgerSubsystem` (wiring BOTH `LedgerAccount`
    // and `AccountClerk`) installed across raw `InMemoryStore` AND namespaced `FjallStore`.
    let full_mem_app = within(
        App::new()
            .store(InMemoryStore::new())
            .install(FullLedgerSubsystem)
            .start(),
    )
    .await
    .expect("full subsystem on InMemoryStore starts");
    verify_clerk_operations(&full_mem_app.actor::<AccountClerk, _>(), "full-mem").await;
    within(full_mem_app.shutdown())
        .await
        .expect("full in-memory app retires");

    let dir = tempdir().expect("tempdir");
    let fjall = FjallStore::builder(dir.path()).open().expect("open fjall");
    let fjall_config =
        StoreConfig::new(Store::new(fjall)).namespace(ledger_namespace("prod", "acme", "fjall"));
    let full_fjall_app = within(
        App::new()
            .store(fjall_config)
            .install(FullLedgerSubsystem)
            .start(),
    )
    .await
    .expect("full subsystem on FjallStore starts");
    verify_clerk_operations(&full_fjall_app.actor::<AccountClerk, _>(), "full-fjall").await;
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
        AppendError::Store(cause) => AppendError::Store(JournalFault::Backing(cause)),
        _ => panic!("unexpected append error variant from pinned InMemoryStore"),
    }
}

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
    ) -> Result<AuthorityChange, JournalFault> {
        Ok(self
            .inner
            .raw()
            .transfer_authority(stream, expected)
            .await?)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<InMemoryAllPos>, JournalFault> {
        Ok(self.inner.raw().lookup_command(stream, key).await?)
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
    ) -> Result<PolicyRead<InMemoryAllPos>, JournalFault> {
        Ok(self.inner.raw().read_policy(stream, key).await?)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, JournalFault> {
        Ok(self
            .inner
            .raw()
            .compare_policy(stream, expected, value)
            .await?)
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
    let app = within(
        App::new()
            .store(FaultInjectingStore::new(Arc::clone(&fail_commits)))
            .install(FullLedgerSubsystem)
            .start(),
    )
    .await
    .expect("fault-injecting app starts");

    let clerk: ActorRef<AccountClerk> = app.actor();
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

    let quarantine_app = within(
        App::new()
            .store(raw_store)
            .install(FullLedgerSubsystem)
            .start(),
    )
    .await
    .expect("quarantine app starts");
    let corrupt_read = within(
        quarantine_app
            .entity_read_only::<LedgerAccount, _>("corrupt-ledger")
            .state(),
    )
    .await;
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

#[cfg(feature = "axum")]
const fn assert_client_ingress_safe<Actors: bombay::NoExposedActors, S, I>(_: &App<Actors, S, I>) {}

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
    let assignments_only_app = within(
        App::new()
            .store(assignments_only_cfg)
            .actor(LedgerAccount)
            .start(),
    )
    .await
    .expect("assignments-only app starts");
    let unsupported_only = within(
        assignments_only_app
            .entity::<LedgerAccount, _>("acct-1")
            .quiesce(&freeze),
    )
    .await;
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
    let no_mig_app = within(App::new().store(no_mig_cfg).actor(LedgerAccount).start())
        .await
        .expect("no-migration app starts");
    let unsupported_err = within(
        no_mig_app
            .entity::<LedgerAccount, _>("acct-1")
            .quiesce(&freeze),
    )
    .await;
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
    let with_mig_app = {
        let builder = App::new().store(with_mig_cfg).actor(LedgerAccount);
        #[cfg(feature = "axum")]
        assert_client_ingress_safe(&builder);
        within(builder.start())
            .await
            .expect("with-migration app starts")
    };
    let reached_migration = within(
        with_mig_app
            .entity::<LedgerAccount, _>("acct-1")
            .quiesce(&freeze),
    )
    .await;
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
    use bombay::ports::placement::{
        Holder, InMemoryPlacementAuthority, MemberEligibility, MigrationAuthorityPort,
        PlacementAuthorityPort, QuiescedImage, RuntimeSessionId, SourceFreeze, StaticMembership,
        StreamVersion,
    };
    use bombay::prelude::*;
    use bombay::remote::{Network, NodeAid};
    use bombay::testing::SimulatedMeshIdentity;
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis_store::Store;

    use super::application_support::within;
    use super::network_support::certificates::{Holder as CertHolder, deployment_roots, endpoints};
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

        let app = within(
            App::new()
                .store(config)
                .test_identity(SimulatedMeshIdentity::new(
                    host_aid,
                    ns.deployment().clone(),
                    Network::peer(
                        Some(endpoints(&CertHolder::Recipient, vec![host_addr])),
                        None,
                        deployment_roots(),
                    ),
                    0x5eed,
                ))
                .actor(LedgerAccount)
                .start(),
        )
        .await
        .expect("live source app starts");

        let entity = app.entity::<LedgerAccount, _>("acct-migrating");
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
// 4. `outbox_for` and `reminders_for` Retained-Store Construction
// =============================================================================

#[derive(Clone)]
struct StartupDriversProbe {
    outbox: Arc<MnesisOutbox<InMemoryStore>>,
    reminders: Arc<MnesisReminders<InMemoryStore>>,
}

#[bombay::actor]
impl StartupDriversProbe {
    fn addressing(&self) -> OutboxStreamAddressing {
        self.outbox.addressing().clone()
    }

    async fn count_due_reminders(&self, scope: bombay::ports::outbox::OwnedStreamScope) -> usize {
        self.reminders
            .load_actionable(
                &scope,
                PersistentTimestamp::from_unix_millis(50_000),
                None,
                NonZeroUsize::new(10).expect("batch limit"),
            )
            .await
            .expect("startup reminders handle loads actionable items")
            .records()
            .len()
    }
}

#[tokio::test]
async fn outbox_for_and_reminders_for_construct_working_handles_from_retained_store() {
    let ns = ledger_namespace("drivers-dep", "tenant-d", "ledger");
    let config = StoreConfig::new(Store::new(InMemoryStore::new())).namespace(ns.clone());

    let running = within(
        App::new()
            .store(config)
            .install(FullLedgerSubsystem)
            .actor_with(|ctx| StartupDriversProbe {
                outbox: Arc::new(ctx.outbox_for::<LedgerAccount, _>()),
                reminders: Arc::new(ctx.reminders_for::<LedgerAccount, _>()),
            })
            .start(),
    )
    .await
    .expect("app with retained store starts");

    let probe: ActorRef<StartupDriversProbe> = running.actor();
    assert_eq!(
        within(probe.addressing()).await.expect("probe addressing"),
        OutboxStreamAddressing::Namespaced(ns.clone())
    );

    let entity: EntityRef<LedgerAccount> = running.entity::<LedgerAccount, _>("acct-retained");
    let outbox_scope = entity.outbox_scope();
    let reminder_scope = entity.reminder_scope();
    assert_eq!(outbox_scope, reminder_scope);

    let outbox_draft = OutboxDraft::new(
        OwnedOutboxRoute::External {
            destination: Arc::from(&b"ledger-audit-sink"[..]),
            contract: ExternalEffectContract::Idempotent,
        },
        &b"ledger-credited-100"[..],
    );
    let outbox_decision = within(entity.handle_with_outbox(Credit(100), &[outbox_draft]))
        .await
        .expect("commit with outbox draft");
    assert_eq!(
        outbox_decision,
        Decision::Changed(LedgerBalance {
            total: 100,
            movements: 1,
        })
    );

    let reminder_draft = ReminderDraft::upsert(
        &b"monthly-statement"[..],
        ReminderSchedule::Once {
            due: PersistentTimestamp::from_unix_millis(5_000),
        },
        &b"statement-due"[..],
    )
    .expect("valid reminder draft");
    let reminder_decision = within(entity.handle_with_reminders(Credit(25), &[reminder_draft]))
        .await
        .expect("commit with reminder draft");
    assert_eq!(
        reminder_decision,
        Decision::Changed(LedgerBalance {
            total: 125,
            movements: 2,
        })
    );

    let outbox: MnesisOutbox<InMemoryStore> = running.outbox_for::<LedgerAccount, _>();
    assert_eq!(outbox.addressing(), &OutboxStreamAddressing::Namespaced(ns));
    let actionable_outbox = within(outbox.load_actionable(
        &outbox_scope,
        OutboxTime::from_unix_millis(50_000),
        None,
        NonZeroUsize::new(10).expect("batch limit"),
    ))
    .await
    .expect("load actionable outbox records");
    assert_eq!(actionable_outbox.records().len(), 1);
    assert_eq!(
        actionable_outbox.records()[0].intent().payload(),
        b"ledger-credited-100"
    );

    let reminders: MnesisReminders<InMemoryStore> = running.reminders_for::<LedgerAccount, _>();
    let actionable_reminders = within(reminders.load_actionable(
        &reminder_scope,
        PersistentTimestamp::from_unix_millis(50_000),
        None,
        NonZeroUsize::new(10).expect("batch limit"),
    ))
    .await
    .expect("load actionable reminder records");
    assert_eq!(actionable_reminders.records().len(), 1);
    assert_eq!(
        actionable_reminders.records()[0].payload(),
        b"statement-due"
    );

    // StartupContext-constructed `MnesisReminders` shares the same store and addressing.
    assert_eq!(
        within(probe.count_due_reminders(reminder_scope))
            .await
            .expect("probe reminder count"),
        1
    );

    within(running.shutdown())
        .await
        .expect("retained-store app retires");
}
