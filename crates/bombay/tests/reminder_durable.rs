//! Native `mnesis-store` reminder persistence (`MnesisReminders`), `FjallStore` crash/reopen,
//! `REM-02` atomic reminder mutations, `REM-03` adoption & epoch fencing, `REM-05` zero-window
//! crash recovery & idempotency, `REM-06` cancel/reschedule/passivation races, CAS retry
//! revalidation, and defect-inversion tests (`#509` Step 2).
#![cfg(feature = "durable")]

mod application_support;

use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use application_support::within;
use bombay::durable::{
    Accepted, AuthorityError, CommandGeneration, Decision, DeduplicationStop, EntityError, Handled,
    Hosted, HostingEpoch, MnesisReminders, MnesisRemindersError, Namespace, PrepareError,
    ReminderRefusal, ReminderStreamAddressing, Resolution, StoreConfig, Uncertainty,
};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::ports::outbox::{
    FixedOutboxClock, OutboxDispatch, OutboxDraft, OutboxPort, OutboxRelay, OutboxShutdownReason,
    OutboxShutdownReport, OutboxTime, OutboxTransportPort, OwnedOutboxRoute, PublicationAck,
    PublicationConfirmation, PublicationOutcome,
};
use bombay::ports::reminder::{
    CatchUpPolicy, DeduplicationLookup, FixedPersistentClock, OwnedReminderClaim,
    OwnedReminderHead, OwnedReminderHorizon, OwnedReminderKey, OwnedReminderProgress,
    OwnedReminderToken, OwnedStreamScope, PersistentTimestamp, ReminderAuthority,
    ReminderClaimProposal, ReminderCommit, ReminderConsumptionProposal, ReminderCursor,
    ReminderDecision, ReminderDeliveryOutcome, ReminderDeliveryPort, ReminderDispatch,
    ReminderDispatcher, ReminderDispatcherConfig, ReminderDraft, ReminderGeneration,
    ReminderLookup, ReminderPending, ReminderPort, ReminderSchedule, ReminderScheduleMachine,
    ReminderShutdownReason, ReminderShutdownReport, canonical_reminder_command_bytes,
};
use bombay::prelude::*;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRead,
    PolicyRevision, PolicyValue, Recording,
};
use mnesis_store::{
    AppendError, EventType, Payload, PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey,
    pending_envelope, wire,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

// =============================================================================
// Shared Test Aggregate, Delivery Bridge & Fixtures
// =============================================================================

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum BillingEvent {
    Armed(u64),
    Ticked(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct BillingState {
    armed_count: u64,
    ticks: Vec<String>,
}

impl AggregateState for BillingState {
    type Event = BillingEvent;

    fn initial() -> Self {
        Self {
            armed_count: 0,
            ticks: Vec::new(),
        }
    }

    fn apply(mut self, event: &BillingEvent) -> Self {
        match event {
            BillingEvent::Armed(amount) => {
                self.armed_count = self.armed_count.saturating_add(*amount);
            }
            BillingEvent::Ticked(label) => {
                self.ticks.push(label.clone());
            }
        }
        self
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("billing rejected: {0}")]
struct BillingRejected(String);

#[mnesis::aggregate(state = BillingState, error = BillingRejected, id = String)]
struct BillingAccount;

struct Arm(u64);
struct DoubleArm(u64, u64);
struct ApplyTick(String);
struct RejectTick(String);
struct NoOpCommand;

impl Handle<Arm> for BillingAccount {
    fn handle(
        _: &BillingState,
        Arm(amount): Arm,
    ) -> Result<Option<Events<BillingEvent>>, BillingRejected> {
        Ok(Some(Events::new(BillingEvent::Armed(amount))))
    }
}

impl Handle<DoubleArm, 1> for BillingAccount {
    fn handle(
        _: &BillingState,
        DoubleArm(first, second): DoubleArm,
    ) -> Result<Option<Events<BillingEvent, 1>>, BillingRejected> {
        let mut events = Events::<BillingEvent, 1>::new(BillingEvent::Armed(first));
        events.add(BillingEvent::Armed(second));
        Ok(Some(events))
    }
}

impl Handle<ApplyTick> for BillingAccount {
    fn handle(
        _: &BillingState,
        ApplyTick(label): ApplyTick,
    ) -> Result<Option<Events<BillingEvent>>, BillingRejected> {
        Ok(Some(Events::new(BillingEvent::Ticked(label))))
    }
}

impl Handle<RejectTick> for BillingAccount {
    fn handle(
        _: &BillingState,
        RejectTick(reason): RejectTick,
    ) -> Result<Option<Events<BillingEvent>>, BillingRejected> {
        Err(BillingRejected(reason))
    }
}

impl Handle<NoOpCommand> for BillingAccount {
    fn handle(
        _: &BillingState,
        NoOpCommand: NoOpCommand,
    ) -> Result<Option<Events<BillingEvent>>, BillingRejected> {
        Ok(None)
    }
}

fn ts(ms: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(ms)
}

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn cmd_gen(value: u64) -> CommandGeneration {
    CommandGeneration::new(NonZeroU64::new(value).expect("non-zero generation"))
}

fn rem_gen(value: u64) -> ReminderGeneration {
    ReminderGeneration::new(NonZeroU64::new(value).expect("non-zero reminder generation"))
        .expect("valid reminder generation")
}

fn once_draft(id: &[u8], due_ms: u64, payload: &[u8]) -> ReminderDraft {
    ReminderDraft::upsert(id, ReminderSchedule::Once { due: ts(due_ms) }, payload)
        .expect("valid Once schedule")
}

fn periodic_draft(
    id: &[u8],
    first_ms: u64,
    interval_ms: u64,
    catch_up: CatchUpPolicy,
    payload: &[u8],
) -> ReminderDraft {
    ReminderDraft::upsert(
        id,
        ReminderSchedule::Periodic {
            first: ts(first_ms),
            interval_ms: NonZeroU64::new(interval_ms).expect("non-zero interval"),
            catch_up,
        },
        payload,
    )
    .expect("valid Periodic schedule")
}

fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol name")
}

fn test_namespace(deployment: &str, family: &str) -> Namespace {
    let deployment =
        DeploymentId::try_from(Box::<str>::from(deployment)).expect("valid deployment");
    let tenant = TenantId::try_from(Box::<str>::from("acme")).expect("valid tenant");
    let family = protocol_name(family);
    let controller = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .expect("valid controller AID");
    Namespace::new(deployment, tenant, family, controller)
}

fn batch_limit(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero batch limit")
}

#[derive(Debug, thiserror::Error)]
#[error("delivery bridge error: {0}")]
struct BridgeError(String);

/// Delivery bridge routing `ReminderDispatch` directly into `EntityRef::deliver_reminder`.
struct EntityReminderBridge<Backend>
where
    Backend: PolicyInbox + 'static,
{
    entity: Arc<bombay::durable::EntityRef<BillingAccount, Backend>>,
    delivered_tokens: Arc<Mutex<Vec<OwnedReminderToken>>>,
    captured_dispatches: Arc<Mutex<Vec<ReminderDispatch>>>,
    reject_delivery: bool,
}

impl<Backend> EntityReminderBridge<Backend>
where
    Backend: PolicyInbox + 'static,
{
    fn new(entity: bombay::durable::EntityRef<BillingAccount, Backend>) -> Self {
        Self {
            entity: Arc::new(entity),
            delivered_tokens: Arc::new(Mutex::new(Vec::new())),
            captured_dispatches: Arc::new(Mutex::new(Vec::new())),
            reject_delivery: false,
        }
    }

    fn with_rejection(mut self) -> Self {
        self.reject_delivery = true;
        self
    }

    fn delivered_count(&self) -> usize {
        self.delivered_tokens.lock().len()
    }

    fn captured(&self) -> Vec<ReminderDispatch> {
        self.captured_dispatches.lock().clone()
    }
}

impl<Backend> ReminderDeliveryPort for EntityReminderBridge<Backend>
where
    Backend: PolicyInbox + 'static,
{
    type Error = BridgeError;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, Self::Error> {
        self.captured_dispatches.lock().push(dispatch.clone());
        let label = format!(
            "{}:g{}:s{}:{}",
            String::from_utf8_lossy(dispatch.key().id()),
            dispatch.token().generation().get(),
            dispatch.token().sequence(),
            String::from_utf8_lossy(dispatch.payload())
        );
        let outcome = if self.reject_delivery {
            self.entity
                .deliver_reminder(dispatch, RejectTick(label))
                .await
        } else {
            self.entity
                .deliver_reminder(dispatch, ApplyTick(label))
                .await
        };
        match outcome {
            Ok(Handled::Decided(Decision::Changed(_) | Decision::NoOp(_))) => {
                self.delivered_tokens.lock().push(dispatch.token().clone());
                Ok(ReminderDeliveryOutcome::Consumed)
            }
            Ok(Handled::Decided(Decision::Rejected(_))) => Ok(ReminderDeliveryOutcome::Rejected),
            Ok(Handled::Recorded(_)) => Ok(ReminderDeliveryOutcome::AlreadyConsumed),
            Err(EntityError::ReminderRefused(
                ReminderRefusal::Absent | ReminderRefusal::StaleDelivery,
            )) => Ok(ReminderDeliveryOutcome::Stale),
            Err(EntityError::ReminderRefused(ReminderRefusal::EpochFenced(mismatch))) => {
                Ok(ReminderDeliveryOutcome::EpochFenced {
                    observed: mismatch.current(),
                })
            }
            Err(EntityError::WriterNotActive { .. } | EntityError::Busy) => {
                Ok(ReminderDeliveryOutcome::Deferred)
            }
            Err(EntityError::UncertainReminder { .. }) => Ok(ReminderDeliveryOutcome::Uncertain),
            Err(other) => Err(BridgeError(format!("{other:?}"))),
        }
    }
}

/// Delivery probe that captures claimed dispatches and returns `Deferred` (without delivering)
/// so tests can exercise crash-mid-claim, passivation, cancel-while-claimed, and direct
/// `EntityRef::deliver_reminder` calls using authentic `ReminderDispatcher`-built dispatches.
struct CaptureOnlyDelivery {
    captured: Mutex<Vec<ReminderDispatch>>,
}

impl CaptureOnlyDelivery {
    fn new() -> Self {
        Self {
            captured: Mutex::new(Vec::new()),
        }
    }

    fn take(&self) -> Vec<ReminderDispatch> {
        core::mem::take(&mut *self.captured.lock())
    }
}

impl ReminderDeliveryPort for CaptureOnlyDelivery {
    type Error = BridgeError;

    fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> impl Future<Output = Result<ReminderDeliveryOutcome, Self::Error>> + Send {
        self.captured.lock().push(dispatch.clone());
        ready(Ok(ReminderDeliveryOutcome::Deferred))
    }
}

// =============================================================================
// Fault-Injecting PolicyInbox Wrapper (CAS Retry, Uncertainty & Contradictions)
// =============================================================================

#[derive(Clone)]
enum CommitFault {
    ConflictOnce { actual: Option<Version> },
    ContradictoryConflictSameActual,
    StaleAuthorityWithSameEpoch,
    StalePolicyUnchangedRevision,
    StalePolicyAdvance { policy: PolicyValue },
    UncertainStoreError,
    HeadRegressed { actual: Option<Version> },
}

type AsyncConflictHook = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

struct FaultState {
    next_slot_commit_fault: Option<CommitFault>,
    next_delivery_commit_fault: Option<CommitFault>,
    on_conflict_hook: Option<AsyncConflictHook>,
    slot_commits_seen: usize,
}

#[derive(Clone)]
struct FaultInbox {
    inner: Arc<InMemoryStore>,
    state: Arc<Mutex<FaultState>>,
}

impl FaultInbox {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemoryStore::new()),
            state: Arc::new(Mutex::new(FaultState {
                next_slot_commit_fault: None,
                next_delivery_commit_fault: None,
                on_conflict_hook: None,
                slot_commits_seen: 0,
            })),
        }
    }

    fn arm_slot_fault(&self, fault: CommitFault) {
        self.state.lock().next_slot_commit_fault = Some(fault);
    }

    fn arm_delivery_fault(&self, fault: CommitFault) {
        self.state.lock().next_delivery_commit_fault = Some(fault);
    }

    fn arm_async_conflict_hook<F>(&self, hook: impl FnOnce() -> F + Send + 'static)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut guard = self.state.lock();
        guard.next_slot_commit_fault = Some(CommitFault::ConflictOnce { actual: None });
        guard.on_conflict_hook = Some(Box::new(move || Box::pin(hook())));
    }

    fn slot_commits_seen(&self) -> usize {
        self.state.lock().slot_commits_seen
    }
}

impl RawEventStore for FaultInbox {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllPosition = InMemoryAllPos;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;

    async fn read_stream(
        &self,
        stream_id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        self.inner.read_stream(stream_id, from).await
    }

    async fn append(
        &self,
        stream_id: &StreamKey,
        expected: Option<Version>,
        events: mnesis_store::PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner.append(stream_id, expected, events).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        self.inner.read_all(from).await
    }
}

impl CommandInbox for FaultInbox {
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

impl PolicyInbox for FaultInbox {
    fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> impl Future<Output = Result<PolicyRead<Self::AllPosition>, Self::Error>> + Send {
        self.inner.read_policy(stream, key)
    }

    fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        proposed: PolicyValue,
    ) -> impl Future<Output = Result<PolicyChange, Self::Error>> + Send {
        self.inner.compare_policy(stream, expected, proposed)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        let is_slot = write.key.id[0] == 0x04;
        let is_delivery = write.key.id[0] == 0x00 && (write.key.id[31] & 1 == 1);
        let (fault, hook) = {
            let mut guard = self.state.lock();
            if is_slot {
                guard.slot_commits_seen += 1;
                (
                    guard.next_slot_commit_fault.take(),
                    guard.on_conflict_hook.take(),
                )
            } else if is_delivery {
                (guard.next_delivery_commit_fault.take(), None)
            } else {
                (None, None)
            }
        };
        if let Some(fault) = fault {
            match fault {
                CommitFault::ConflictOnce { actual } => {
                    if let Some(run_hook) = hook {
                        run_hook().await;
                    }
                    return Err(AppendError::Conflict {
                        stream_id: mnesis::ErrorId::from_display(stream),
                        expected: write.expected,
                        actual,
                    });
                }
                CommitFault::ContradictoryConflictSameActual => {
                    return Err(AppendError::Conflict {
                        stream_id: mnesis::ErrorId::from_display(stream),
                        expected: write.expected,
                        actual: write.expected,
                    });
                }
                CommitFault::StaleAuthorityWithSameEpoch => {
                    return Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority {
                        current: Some(write.epoch),
                    }));
                }
                CommitFault::StalePolicyUnchangedRevision => {
                    let read = self
                        .inner
                        .read_policy(stream, None)
                        .await
                        .map_err(AppendError::Store)?;
                    return Ok(GuardedCommit::StalePolicy(read));
                }
                CommitFault::StalePolicyAdvance { policy } => {
                    let change = self
                        .inner
                        .compare_policy(stream, expected_policy, policy)
                        .await
                        .map_err(AppendError::Store)?;
                    assert!(matches!(change, PolicyChange::Applied(_)));
                    let read = self
                        .inner
                        .read_policy(stream, None)
                        .await
                        .map_err(AppendError::Store)?;
                    return Ok(GuardedCommit::StalePolicy(read));
                }
                CommitFault::UncertainStoreError => {
                    return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
                }
                CommitFault::HeadRegressed { actual } => {
                    return Ok(GuardedCommit::HeadRegressed { actual });
                }
            }
        }
        self.inner
            .commit_guarded(stream, expected_policy, write)
            .await
    }
}

fn encode_policy_bytes(issued: u64, expired: u64) -> PolicyValue {
    let mut bytes = [0u8; 17];
    bytes[0] = 1;
    bytes[1..9].copy_from_slice(&issued.to_be_bytes());
    bytes[9..17].copy_from_slice(&expired.to_be_bytes());
    PolicyValue::from_slice(&bytes).expect("17-byte policy fits")
}

fn open_fjall_store(dir: &Path) -> Store<FjallStore> {
    FjallStore::builder(dir)
        .open()
        .expect("open fjall")
        .into_store()
}

async fn stream_epoch<Backend: PolicyInbox>(
    store: &Store<Backend>,
    stream: &StreamKey,
) -> Option<NonZeroU64> {
    store
        .raw()
        .read_policy(stream, None)
        .await
        .expect("read_policy")
        .epoch
}

async fn stream_head<Backend: PolicyInbox>(
    store: &Store<Backend>,
    stream: &StreamKey,
) -> Option<Version> {
    store
        .raw()
        .read_policy(stream, None)
        .await
        .expect("read_policy")
        .head
}

// =============================================================================
// REM-02: Atomic Reminder Mutations, Metadata Coexistence & Addressing
// =============================================================================

#[tokio::test]
async fn rem02_atomic_upsert_and_cancel_commit_inmemory_and_fjall() {
    within(async {
        let mem_app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start memory app");
        verify_atomic_upsert_and_cancel(
            &mem_app.entity::<BillingAccount, _>("acct-1"),
            &mem_app.reminders_for::<BillingAccount, _>(),
        )
        .await;
        mem_app.shutdown().await.expect("shutdown memory app");

        let dir = tempdir().expect("tempdir");
        let fjall_app = App::new()
            .store(open_fjall_store(dir.path()))
            .actor(BillingAccount)
            .start()
            .await
            .expect("start fjall app");
        verify_atomic_upsert_and_cancel(
            &fjall_app.entity::<BillingAccount, _>("acct-fjall"),
            &fjall_app.reminders_for::<BillingAccount, _>(),
        )
        .await;
        fjall_app.shutdown().await.expect("shutdown fjall app");
    })
    .await;
}

async fn verify_atomic_upsert_and_cancel<Backend: PolicyInbox + 'static>(
    entity: &bombay::durable::EntityRef<BillingAccount, Backend>,
    reminders: &MnesisReminders<Backend>,
) {
    let scope = entity.reminder_scope();
    let d1 = once_draft(b"invoice-1", 1_000, b"pay-10");
    let d2 = once_draft(b"invoice-2", 2_000, b"pay-20");
    let decision = entity
        .handle_with_reminders(DoubleArm(3, 4), &[d1, d2])
        .await
        .expect("atomic upsert commit");
    assert_eq!(
        decision,
        Decision::Changed(BillingState {
            armed_count: 7,
            ticks: Vec::new(),
        })
    );
    let key1 = OwnedReminderKey::new(scope.clone(), b"invoice-1".as_slice());
    let key2 = OwnedReminderKey::new(scope, b"invoice-2".as_slice());
    assert_record_state(reminders, &key1, rem_gen(1), b"pay-10").await;
    assert_record_state(reminders, &key2, rem_gen(2), b"pay-20").await;

    // Cancel key1 (does NOT consume generation) and upsert key2 (consumes generation 3).
    let cancel_and_reschedule = [
        ReminderDraft::cancel(b"invoice-1".as_slice()),
        once_draft(b"invoice-2", 3_000, b"pay-30"),
    ];
    let decision = entity
        .handle_with_reminders(Arm(1), &cancel_and_reschedule)
        .await
        .expect("cancel and reschedule commit");
    assert!(matches!(decision, Decision::Changed(s) if s.armed_count == 8));

    let snap1_after = reminders.load_record(&key1).await.expect("load cancelled");
    assert!(snap1_after.record().is_none());
    assert_record_state(reminders, &key2, rem_gen(3), b"pay-30").await;
}

async fn assert_record_state<Backend: PolicyInbox + 'static>(
    reminders: &MnesisReminders<Backend>,
    key: &OwnedReminderKey,
    expected_gen: ReminderGeneration,
    expected_payload: &[u8],
) {
    let snap = reminders.load_record(key).await.expect("load record");
    assert_eq!(snap.authority_epoch(), Some(epoch(1)));
    let rec = snap.record().expect("record present");
    assert_eq!(rec.head().generation(), expected_gen);
    assert_eq!(rec.payload(), expected_payload);
}

#[tokio::test]
async fn rem02_noop_rejected_with_reminder_requires_events() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-noop");
        let draft = once_draft(b"never", 1_000, b"x");
        let err = entity
            .handle_with_reminders(NoOpCommand, &[draft])
            .await
            .expect_err("NoOp with reminder drafts must fail");
        assert!(matches!(
            err,
            EntityError::Store(ref res) if matches!(res.as_ref(), Resolution::Prepare(PrepareError::ReminderRequiresEvents))
        ));

        let reminders = app.reminders_for::<BillingAccount, _>();
        let page = reminders
            .load_actionable(&entity.reminder_scope(), ts(5_000), None, batch_limit(10))
            .await
            .expect("load actionable");
        assert_eq!(page.records(), []);
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem02_conflicting_retry_drafts_refused_and_recover_with_reminders() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-idem");

        // Empty reminder drafts match handle_with_id identically.
        let id_empty = entity.issue_command_id().await.expect("issue");
        let first = entity
            .handle_with_id_and_reminders(id_empty, b"cmd-a", Arm(5), &[])
            .await
            .expect("empty drafts commit");
        assert!(matches!(first, Handled::Decided(Decision::Changed(_))));
        let replay_plain = entity
            .handle_with_id(id_empty, b"cmd-a", Arm(99))
            .await
            .expect("plain retry matches empty drafts");
        assert!(matches!(replay_plain, Handled::Recorded(_)));

        // Non-empty reminder drafts domain-separate over (payload, drafts).
        let id_rem = entity.issue_command_id().await.expect("issue");
        let drafts = [once_draft(b"r1", 1_000, b"p1")];
        let committed = entity
            .handle_with_id_and_reminders(id_rem, b"cmd-b", Arm(2), &drafts)
            .await
            .expect("commit with reminders");
        assert!(matches!(committed, Handled::Decided(Decision::Changed(_))));

        let identical_retry = entity
            .handle_with_id_and_reminders(id_rem, b"cmd-b", Arm(99), &drafts)
            .await
            .expect("identical retry recorded");
        assert!(matches!(
            identical_retry,
            Handled::Recorded(r) if r.accepted == Accepted::Changed(())
        ));

        let altered_drafts = [once_draft(b"r1", 2_000, b"p1")];
        let conflict = entity
            .handle_with_id_and_reminders(id_rem, b"cmd-b", Arm(99), &altered_drafts)
            .await
            .expect_err("altered drafts must conflict");
        assert!(matches!(
            conflict,
            EntityError::Store(ref res) if matches!(
                res.as_ref(),
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            )
        ));

        let recovered = entity
            .recover_with_reminders(id_rem, b"cmd-b", &drafts)
            .await
            .expect("recover with reminders")
            .expect("recorded");
        assert_eq!(recovered.accepted, Accepted::Changed(()));
        assert_eq!(entity.state().await.expect("state").armed_count, 7);
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem02_outbox_and_reminder_metadata_coexistence() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-coexist");
        let scope = entity.reminder_scope();

        let outbox_draft = OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient: OwnedStreamScope::new("local", "", b"target".as_slice()),
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            b"outbox-body".as_slice(),
        );
        entity
            .handle_with_outbox(Arm(1), &[outbox_draft])
            .await
            .expect("outbox commit");
        entity.handle(Arm(2)).await.expect("plain gap event");
        entity
            .handle_with_reminders(Arm(3), &[once_draft(b"rem-1", 1_000, b"rem-body")])
            .await
            .expect("reminder commit");
        entity.handle(Arm(4)).await.expect("trailing plain event");

        let outbox = app.outbox_for::<BillingAccount, _>();
        let outbox_page = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(10_000),
                None,
                batch_limit(10),
            )
            .await
            .expect("load outbox");
        assert_eq!(outbox_page.records().len(), 1);
        assert_eq!(outbox_page.records()[0].intent().payload(), b"outbox-body");

        let reminders = app.reminders_for::<BillingAccount, _>();
        let rem_page = reminders
            .load_actionable(&scope, ts(10_000), None, batch_limit(10))
            .await
            .expect("load reminders");
        assert_eq!(rem_page.records().len(), 1);
        assert_eq!(rem_page.records()[0].head().generation(), rem_gen(1));
        assert_eq!(rem_page.records()[0].payload(), b"rem-body");
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem02_concurrent_incremental_scan_generation_determinism() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-scan");
        let scope = entity.reminder_scope();

        entity
            .handle_with_reminders(
                Arm(1),
                &[
                    once_draft(b"a", 1_000, b"a1"),
                    once_draft(b"a", 1_500, b"a2"),
                ],
            )
            .await
            .expect("batch 1");
        entity.handle(Arm(1)).await.expect("gap");
        entity
            .handle_with_reminders(
                Arm(1),
                &[
                    ReminderDraft::cancel(b"a".as_slice()),
                    once_draft(b"b", 2_000, b"b1"),
                ],
            )
            .await
            .expect("batch 2");

        // Fresh cold MnesisReminders shared across 16 concurrent readers.
        let cold_reminders = Arc::new(MnesisReminders::new(
            store,
            ReminderStreamAddressing::Dedicated,
        ));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let port = Arc::clone(&cold_reminders);
            let sc = scope.clone();
            tasks.spawn(async move {
                let page = port
                    .load_actionable(&sc, ts(5_000), None, batch_limit(10))
                    .await
                    .expect("concurrent load");
                assert_eq!(page.records().len(), 1);
                assert_eq!(page.records()[0].head().key().id(), b"b");
                assert_eq!(page.records()[0].head().generation(), rem_gen(3));
                assert_eq!(page.records()[0].payload(), b"b1");
            });
        }
        while let Some(res) = tasks.join_next().await {
            res.expect("reader task succeeded");
        }
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem02_all_hosting_modes_scope_and_addressing() {
    within(async {
        // 1. DedicatedFamily
        let fam_app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount.family(protocol_name("billing")))
            .start()
            .await
            .expect("start family app");
        let fam_entity = fam_app.entity::<BillingAccount, _>("e-fam");
        assert_eq!(fam_entity.reminder_scope().deployment(), "local");
        assert_eq!(fam_entity.reminder_scope().family(), "billing");
        fam_entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 1_000, b"fam")])
            .await
            .expect("commit family");
        let fam_port = fam_app.reminders_for::<BillingAccount, _>();
        let fam_page = fam_port
            .load_actionable(
                &fam_entity.reminder_scope(),
                ts(2_000),
                None,
                batch_limit(10),
            )
            .await
            .expect("load family");
        assert_eq!(fam_page.records().len(), 1);
        let wrong_scope = OwnedStreamScope::new("other", "billing", b"e-fam".as_slice());
        let wrong_res = fam_port
            .load_actionable(&wrong_scope, ts(2_000), None, batch_limit(10))
            .await;
        assert!(matches!(
            wrong_res,
            Err(MnesisRemindersError::WrongScope { .. })
        ));
        fam_app.shutdown().await.expect("shutdown family app");

        // 2. Namespaced
        let ns = test_namespace("prod", "billing");
        let ns_app = App::new()
            .store(StoreConfig::new(Store::new(InMemoryStore::new())).namespace(ns.clone()))
            .actor(BillingAccount)
            .start()
            .await
            .expect("start ns app");
        let ns_entity = ns_app.entity::<BillingAccount, _>("e-ns");
        assert_eq!(ns_entity.reminder_scope().deployment(), "prod");
        assert_eq!(ns_entity.reminder_scope().family(), "billing");
        ns_entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 1_000, b"ns")])
            .await
            .expect("commit ns");
        let ns_port = ns_app.reminders_for::<BillingAccount, _>();
        let ns_page = ns_port
            .load_actionable(
                &ns_entity.reminder_scope(),
                ts(2_000),
                None,
                batch_limit(10),
            )
            .await
            .expect("load ns");
        assert_eq!(ns_page.records().len(), 1);
        ns_app.shutdown().await.expect("shutdown ns app");

        // 3. AssignedExisting addressing round-trip
        let existing_addr = ReminderStreamAddressing::AssignedExisting {
            deployment: ns.deployment().clone(),
            family: ns.family().clone(),
        };
        let existing_scope = existing_addr.scope_for_entity_id(b"legacy-1");
        assert_eq!(
            existing_addr.stream_key(&existing_scope),
            Some(StreamKey::from_slice(b"legacy-1"))
        );
    })
    .await;
}

// =============================================================================
// REM-03: FjallStore Reopen Adoption, Stale Epoch Fencing & EntityRef::activate
// =============================================================================

#[tokio::test]
async fn rem03_fjall_reopen_crash_mid_claim_adopts_and_delivers_once() {
    within(async {
        let dir = tempdir().expect("tempdir");
        let scope;
        let original_bytes;
        let original_cmd_gen;

        // Phase 1: commit reminder and claim at epoch 1, then simulate crash before delivery.
        {
            let app = App::new()
                .store(open_fjall_store(dir.path()))
                .actor(BillingAccount)
                .start()
                .await
                .expect("start fjall phase 1");
            let entity = app.entity::<BillingAccount, _>("acct-crash");
            scope = entity.reminder_scope();
            entity
                .handle_with_reminders(Arm(1), &[once_draft(b"bill", 1_000, b"usd-50")])
                .await
                .expect("schedule reminder");
            let epoch1 = entity
                .hosting_epoch()
                .await
                .expect("epoch")
                .expect("active");
            assert_eq!(epoch1, epoch(1));

            let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());
            let capture = Arc::new(CaptureOnlyDelivery::new());
            let dispatcher =
                ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
            let report = dispatcher
                .drain_scope(&scope, epoch1, ts(1_500))
                .await
                .expect("claim at epoch 1");
            assert_eq!(report.claimed, 1);
            assert_eq!(report.deferred, 1);

            let captured = capture.take();
            assert_eq!(captured.len(), 1);
            original_bytes = captured[0].original().to_vec();
            original_cmd_gen = captured[0].token().command_generation();
            app.shutdown().await.expect("simulate process stop");
        }

        // Phase 2: reopen FjallStore from disk -> activate() -> adopt epoch 1 claim -> deliver once.
        {
            let app = App::new()
                .store(open_fjall_store(dir.path()))
                .actor(BillingAccount)
                .start()
                .await
                .expect("start fjall phase 2");
            let entity = app.entity::<BillingAccount, _>("acct-crash");
            let epoch2 = entity.activate().await.expect("activate after reopen");
            assert_eq!(epoch2, epoch(2));

            let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());
            let bridge = Arc::new(EntityReminderBridge::new(
                app.entity::<BillingAccount, _>("acct-crash"),
            ));
            let dispatcher =
                ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&bridge));
            let report = dispatcher
                .drain_scope(&scope, epoch2, ts(2_000))
                .await
                .expect("adopt and deliver at epoch 2");
            assert_eq!(report.adopted, 1);
            assert_eq!(report.claimed, 0);
            assert_eq!(report.consumed, 1);
            assert_eq!(bridge.delivered_count(), 1);

            let sent_records = bridge.captured();
            assert_eq!(sent_records.len(), 1);
            assert_eq!(sent_records[0].original(), original_bytes.as_slice());
            assert_eq!(
                sent_records[0].token().command_generation(),
                original_cmd_gen
            );
            assert_eq!(sent_records[0].epoch(), epoch2);

            let state = entity.state().await.expect("state");
            assert_eq!(state.ticks, vec!["bill:g1:s0:usd-50".to_owned()]);

            // Subsequent drain sees completed reminder and performs zero work.
            let second = dispatcher
                .drain_scope(&scope, epoch2, ts(3_000))
                .await
                .expect("second drain");
            assert_eq!(second.inspected, 0);
            app.shutdown().await.expect("shutdown reopened app");
        }
    })
    .await;
}

async fn build_consumption_proposal_for_claimed<Backend: PolicyInbox + 'static>(
    reminders: &MnesisReminders<Backend>,
    key: &OwnedReminderKey,
    active_epoch: HostingEpoch,
) -> ReminderConsumptionProposal {
    let snap = reminders.load_record(key).await.expect("load claimed");
    let rec = snap.record().expect("claimed record");
    let horizon = snap.horizon().expect("horizon");
    let scope = key.scope();
    let machine = ReminderScheduleMachine::new(key.as_key(), active_epoch);
    let authority = ReminderAuthority::new(scope.as_scope(), Some(active_epoch));
    let window = horizon.as_window();
    let ReminderDecision::Dispatch { delivery, original } = machine
        .poll(authority, &rec.head().as_head(), ts(1_500), &window)
        .expect("poll claimed")
    else {
        panic!("expected Dispatch on claimed record");
    };
    let dedup_key = delivery.token().deduplication_key();
    let fence = window
        .classify_scoped::<()>(
            &dedup_key,
            original,
            DeduplicationLookup::Missing(dedup_key),
        )
        .expect("fresh fence");
    let consumption = machine
        .consume(
            authority,
            ReminderLookup::Loaded(rec.head().as_head()),
            &delivery,
            &fence,
        )
        .expect("build consumption");
    ReminderConsumptionProposal::from_consumption(consumption)
}

#[tokio::test]
async fn rem03_stale_epoch_fenced_on_claim_delivery_and_consumption() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-fence");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        // Schedule two reminders at epoch 1: claim r1 (for stale delivery & consumption), leave r2 waiting (for stale claim).
        entity
            .handle_with_reminders(
                Arm(1),
                &[
                    once_draft(b"r1", 1_000, b"p1"),
                    once_draft(b"r2", 5_000, b"p2"),
                ],
            )
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let report = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_500))
            .await
            .expect("claim r1 at epoch 1");
        assert_eq!(report.claimed, 1);
        let stale_dispatch = capture.take().pop().expect("captured epoch-1 dispatch");

        // Prepare stale epoch-1 consumption proposal (for r1) and stale epoch-1 claim proposal (for r2).
        let r1_key = OwnedReminderKey::new(scope.clone(), b"r1".as_slice());
        let r2_key = OwnedReminderKey::new(scope.clone(), b"r2".as_slice());
        let stale_consumption =
            build_consumption_proposal_for_claimed(&reminders, &r1_key, epoch(1)).await;
        let stale_active_claim =
            build_first_claim_at(&reminders, &r2_key, epoch(1), ts(5_000)).await;

        // Passivate and bump stream epoch externally to 2 (entity stays cold!).
        entity.retire().await.expect("retire");
        let stream = StreamKey::from_slice(b"acct-fence");
        let transfer = store
            .raw()
            .transfer_authority(&stream, Some(epoch(1).get()))
            .await
            .expect("external epoch transfer");
        assert_eq!(transfer, AuthorityChange::Advanced(epoch(2).get()));

        // Stale epoch-1 consumption AND claim against active non-pristine epoch-2 stream are fenced!
        let stale_cons_res = reminders
            .commit_consumption(&stale_consumption)
            .await
            .expect("stale commit_consumption");
        assert!(matches!(
            stale_cons_res,
            ReminderCommit::Refused(ReminderRefusal::EpochFenced(m)) if m.current() == Some(epoch(2))
        ));
        let stale_claim_res = reminders
            .commit_claim(&stale_active_claim)
            .await
            .expect("stale commit_claim on active stream");
        assert!(matches!(
            stale_claim_res,
            ReminderCommit::Refused(ReminderRefusal::EpochFenced(m)) if m.current() == Some(epoch(2))
        ));

        // Cold entity refuses stale epoch-1 dispatch with EpochFenced and ZERO epoch theft!
        let cold_err = entity
            .deliver_reminder(&stale_dispatch, ApplyTick("stale".to_owned()))
            .await
            .expect_err("stale dispatch on cold entity must fail");
        assert!(matches!(
            cold_err,
            EntityError::ReminderRefused(ReminderRefusal::EpochFenced(m)) if m.current() == Some(epoch(2))
        ));
        assert_eq!(stream_epoch(&store, &stream).await, Some(epoch(2).get()));

        // Resident entity at epoch 3 refuses stale epoch-1 dispatch with EpochFenced.
        let epoch3 = entity.activate().await.expect("activate at epoch 3");
        assert_eq!(epoch3, epoch(3));
        let resident_err = entity
            .deliver_reminder(&stale_dispatch, ApplyTick("stale-resident".to_owned()))
            .await
            .expect_err("stale dispatch on resident entity must fail");
        assert!(matches!(
            resident_err,
            EntityError::ReminderRefused(ReminderRefusal::EpochFenced(m)) if m.current() == Some(epoch(3))
        ));

        // Pristine stream refuses commit_claim with EpochFenced(None) and never opens policy.
        verify_pristine_claim_fenced(
            &store,
            &reminders,
            &app.entity::<BillingAccount, _>("acct-pristine"),
        )
        .await;
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

async fn build_first_claim_at<Backend: PolicyInbox + 'static>(
    reminders: &MnesisReminders<Backend>,
    key: &OwnedReminderKey,
    active_epoch: HostingEpoch,
    now: PersistentTimestamp,
) -> ReminderClaimProposal {
    let snap = reminders.load_record(key).await.expect("load waiting");
    let rec = snap.record().expect("record");
    let horizon = snap.horizon().expect("horizon");
    let ReminderDecision::Write(update) = ReminderScheduleMachine::new(key.as_key(), active_epoch)
        .poll(
            ReminderAuthority::new(key.scope().as_scope(), Some(active_epoch)),
            &rec.head().as_head(),
            now,
            &horizon.as_window(),
        )
        .expect("poll waiting")
    else {
        panic!("expected Write");
    };
    ReminderClaimProposal::from_update(update, rec.payload())
}

async fn verify_pristine_claim_fenced(
    store: &Store<InMemoryStore>,
    reminders: &MnesisReminders<InMemoryStore>,
    pristine_entity: &bombay::durable::EntityRef<BillingAccount, InMemoryStore>,
) {
    let pristine_stream = StreamKey::from_slice(b"acct-pristine");
    let pristine_key = OwnedReminderKey::new(pristine_entity.reminder_scope(), b"r".as_slice());
    let machine = ReminderScheduleMachine::new(pristine_key.as_key(), epoch(1));
    let head = OwnedReminderHead::scheduled(
        pristine_key.clone(),
        rem_gen(1),
        ReminderSchedule::Once { due: ts(1_000) },
    )
    .expect("head");
    let horizon = OwnedReminderHorizon::new(pristine_entity.reminder_scope(), cmd_gen(1), None)
        .expect("horizon");
    let ReminderDecision::Write(update) = machine
        .poll(
            ReminderAuthority::new(pristine_entity.reminder_scope().as_scope(), Some(epoch(1))),
            &head.as_head(),
            ts(2_000),
            &horizon.as_window(),
        )
        .expect("poll")
    else {
        panic!("expected Write decision");
    };
    let proposal = ReminderClaimProposal::from_update(update, b"p");
    let claim_pristine = reminders
        .commit_claim(&proposal)
        .await
        .expect("commit_claim on pristine");
    assert!(matches!(
        claim_pristine,
        ReminderCommit::Refused(ReminderRefusal::EpochFenced(m)) if m.current().is_none()
    ));
    let pristine_read = store
        .raw()
        .read_policy(&pristine_stream, None)
        .await
        .expect("read pristine");
    assert!(pristine_read.policy.is_none());
    assert!(pristine_read.epoch.is_none());
}

#[tokio::test]
async fn rem03_activate_pristine_cold_resident_and_externally_fenced() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-act");
        let stream = StreamKey::from_slice(b"acct-act");

        // 1. Pristine stream: opens initial window and acquires epoch 1.
        assert_eq!(entity.hosting_epoch().await.expect("epoch"), None);
        let e1 = entity.activate().await.expect("activate pristine");
        assert_eq!(e1, epoch(1));
        assert_eq!(entity.hosting_epoch().await.expect("epoch"), Some(epoch(1)));

        // 2. Resident entity: returns epoch 1 with ZERO epoch bump.
        let e1_again = entity.activate().await.expect("activate resident");
        assert_eq!(e1_again, epoch(1));
        assert_eq!(stream_epoch(&store, &stream).await, Some(epoch(1).get()));

        // 3. Passivated (cold) entity: acquires epoch 2 and hydrates root.
        entity.handle(Arm(42)).await.expect("seed state");
        entity.retire().await.expect("retire");
        let e2 = entity.activate().await.expect("activate cold");
        assert_eq!(e2, epoch(2));
        assert_eq!(entity.state().await.expect("hydrated").armed_count, 42);

        // 4. Externally fenced resident entity: returns Stale and drains, then re-activates at epoch 4.
        let transfer = store
            .raw()
            .transfer_authority(&stream, Some(epoch(2).get()))
            .await
            .expect("external takeover");
        assert_eq!(transfer, AuthorityChange::Advanced(epoch(3).get()));
        let fenced = entity.activate().await.expect_err("externally fenced");
        assert!(matches!(
            fenced,
            EntityError::Store(ref res) if matches!(
                res.as_ref(),
                Resolution::Authority(AuthorityError::Stale { offered, current })
                    if *offered == epoch(2) && *current == Some(epoch(3))
            )
        ));
        let e4 = entity.activate().await.expect("re-activate after drain");
        assert_eq!(e4, epoch(4));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

// =============================================================================
// REM-05: Idempotency, Zero-Window Crash Recovery & Receipt Integrity
// =============================================================================

#[tokio::test]
async fn rem05_deliver_reminder_duplicate_suppression_and_recover_delivery() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-dup");
        let other = app.entity::<BillingAccount, _>("acct-other");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        // Pristine recover_reminder_delivery returns Ok(None) without mutating storage.
        let pristine_key = OwnedReminderKey::new(other.reminder_scope(), b"r".as_slice());
        let pristine_token =
            OwnedReminderToken::new(pristine_key.clone(), rem_gen(1), 0, cmd_gen(1));
        let pristine_orig =
            canonical_reminder_command_bytes(&pristine_key, rem_gen(1), 0, ts(1_000), b"p");
        let recovered_pristine = other
            .recover_reminder_delivery(&pristine_token, &pristine_orig)
            .await
            .expect("pristine recover");
        assert!(recovered_pristine.is_none());
        let other_read = store
            .raw()
            .read_policy(&StreamKey::from_slice(b"acct-other"), None)
            .await
            .expect("read pristine");
        assert!(other_read.policy.is_none());

        // Cross-entity scope rejected pre-I/O with WrongAuthorityScope.
        let wrong_recover = entity
            .recover_reminder_delivery(&pristine_token, &pristine_orig)
            .await;
        assert!(matches!(
            wrong_recover,
            Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope
            ))
        ));

        // Claim and deliver twice directly.
        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 1_000, b"once")])
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim");
        assert_eq!(claim_rep.claimed, 1);
        let dispatch = capture.take().pop().expect("captured");

        // Wrong entity scope on deliver_reminder fails pre-I/O.
        let wrong_deliver = other
            .deliver_reminder(&dispatch, ApplyTick("wrong".to_owned()))
            .await;
        assert!(matches!(
            wrong_deliver,
            Err(EntityError::ReminderRefused(
                ReminderRefusal::WrongAuthorityScope
            ))
        ));

        let first = entity
            .deliver_reminder(&dispatch, ApplyTick("first".to_owned()))
            .await
            .expect("first delivery");
        assert!(matches!(first, Handled::Decided(Decision::Changed(_))));

        // Second delivery on resident entity returns Handled::Recorded.
        let second = entity
            .deliver_reminder(&dispatch, ApplyTick("second".to_owned()))
            .await
            .expect("duplicate delivery");
        assert!(matches!(
            second,
            Handled::Recorded(r) if r.accepted == Accepted::Changed(())
        ));

        // Duplicate delivery on passivated/cold entity ALSO returns Handled::Recorded without epoch bump!
        entity.retire().await.expect("retire");
        let third = entity
            .deliver_reminder(&dispatch, ApplyTick("third".to_owned()))
            .await
            .expect("cold duplicate delivery");
        assert!(matches!(third, Handled::Recorded(_)));
        assert_eq!(
            stream_epoch(&store, &StreamKey::from_slice(b"acct-dup")).await,
            Some(epoch(1).get())
        );

        let recovered = entity
            .recover_reminder_delivery(dispatch.token(), dispatch.original())
            .await
            .expect("recover")
            .expect("recorded");
        assert_eq!(recovered.accepted, Accepted::Changed(()));
        assert_eq!(
            entity.state().await.expect("state").ticks,
            vec!["first".to_owned()]
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

struct ZeroWindowScopes {
    once_scope: OwnedStreamScope,
    periodic_scope: OwnedStreamScope,
    once_key: OwnedReminderKey,
    periodic_key: OwnedReminderKey,
}

async fn seed_zero_window_crash_phase(dir: &Path) -> ZeroWindowScopes {
    let app = App::new()
        .store(open_fjall_store(dir))
        .actor(BillingAccount)
        .start()
        .await
        .expect("start fjall zw phase 1");
    let once_entity = app.entity::<BillingAccount, _>("acct-once-zw");
    let per_entity = app.entity::<BillingAccount, _>("acct-per-zw");
    let once_scope = once_entity.reminder_scope();
    let periodic_scope = per_entity.reminder_scope();
    let once_key = OwnedReminderKey::new(once_scope.clone(), b"once".as_slice());
    let periodic_key = OwnedReminderKey::new(periodic_scope.clone(), b"per".as_slice());

    once_entity
        .handle_with_reminders(Arm(1), &[once_draft(b"once", 1_000, b"o")])
        .await
        .expect("schedule once");
    per_entity
        .handle_with_reminders(
            Arm(1),
            &[periodic_draft(
                b"per",
                1_000,
                1_000,
                CatchUpPolicy::BoundedReplay {
                    max_ticks: NonZeroUsize::new(3).expect("non-zero"),
                },
                b"p",
            )],
        )
        .await
        .expect("schedule periodic");

    let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());
    let capture = Arc::new(CaptureOnlyDelivery::new());
    let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));

    let once_rep = dispatcher
        .drain_scope(&once_scope, epoch(1), ts(1_000))
        .await
        .expect("claim once");
    assert_eq!(once_rep.claimed, 1);
    let once_dispatch = capture.take().pop().expect("once dispatch");
    let per_rep = dispatcher
        .drain_scope(&periodic_scope, epoch(1), ts(3_000))
        .await
        .expect("claim periodic");
    assert_eq!(per_rep.claimed, 1);
    let per_dispatch = capture.take().pop().expect("periodic dispatch");
    assert_eq!(per_dispatch.token().sequence(), 0);

    // Commit command receipts directly WITHOUT calling commit_consumption (simulating crash).
    once_entity
        .deliver_reminder(&once_dispatch, ApplyTick("once-0".to_owned()))
        .await
        .expect("commit once delivery");
    per_entity
        .deliver_reminder(&per_dispatch, ApplyTick("per-0".to_owned()))
        .await
        .expect("commit periodic tick 0");

    // Expire gen(1) on both streams before restart!
    once_entity
        .advance_window(cmd_gen(2), Some(cmd_gen(1)))
        .await
        .expect("expire once gen 1");
    per_entity
        .advance_window(cmd_gen(2), Some(cmd_gen(1)))
        .await
        .expect("expire periodic gen 1");

    app.shutdown().await.expect("simulate crash/stop");
    ZeroWindowScopes {
        once_scope,
        periodic_scope,
        once_key,
        periodic_key,
    }
}

#[tokio::test]
async fn rem05_zero_window_crash_recovery_once_and_periodic_bounded_replay_across_restart_and_expiry()
 {
    within(async {
        let dir = tempdir().expect("tempdir");
        let scopes = seed_zero_window_crash_phase(dir.path()).await;

        let app = App::new()
            .store(open_fjall_store(dir.path()))
            .actor(BillingAccount)
            .start()
            .await
            .expect("start fjall zw phase 2");
        let once_entity = app.entity::<BillingAccount, _>("acct-once-zw");
        let per_entity = app.entity::<BillingAccount, _>("acct-per-zw");
        let once_e2 = once_entity.activate().await.expect("activate once");
        let per_e2 = per_entity.activate().await.expect("activate periodic");
        assert_eq!(once_e2, epoch(2));
        assert_eq!(per_e2, epoch(2));

        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());
        let once_snap = reminders
            .load_record(&scopes.once_key)
            .await
            .expect("load once");
        assert_eq!(
            once_snap.record().expect("once rec").head().progress(),
            &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
        );
        let once_page = reminders
            .load_actionable(&scopes.once_scope, ts(10_000), None, batch_limit(10))
            .await
            .expect("actionable once");
        assert_eq!(once_page.records(), []);

        let per_snap = reminders
            .load_record(&scopes.periodic_key)
            .await
            .expect("load per");
        assert_eq!(
            per_snap.record().expect("per rec").head().progress(),
            &OwnedReminderProgress::Cursor(ReminderCursor::Replay {
                next: 1,
                through: 2,
            })
        );

        let bridge = Arc::new(EntityReminderBridge::new(
            app.entity::<BillingAccount, _>("acct-per-zw"),
        ));
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&bridge));
        let r1 = dispatcher
            .drain_scope(&scopes.periodic_scope, per_e2, ts(3_000))
            .await
            .expect("replay tick 1");
        assert_eq!(r1.claimed, 1);
        assert_eq!(r1.consumed, 1);
        assert_eq!(r1.replay_pending, 1);

        let r2 = dispatcher
            .drain_scope(&scopes.periodic_scope, per_e2, ts(3_000))
            .await
            .expect("replay tick 2");
        assert_eq!(r2.claimed, 1);
        assert_eq!(r2.consumed, 1);
        assert_eq!(r2.replay_pending, 0);

        let ticks = per_entity.state().await.expect("state").ticks;
        assert_eq!(
            ticks,
            vec![
                "per-0".to_owned(),
                "per:g1:s1:p".to_owned(),
                "per:g1:s2:p".to_owned(),
            ]
        );
        assert_eq!(
            once_entity.state().await.expect("once state").ticks,
            vec!["once-0".to_owned()]
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem05_corrupt_or_mismatched_recorded_receipt_rejected_as_malformed() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-corrupt");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 1_000, b"payload")])
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim");
        assert_eq!(claim_rep.claimed, 1);
        let dispatch = capture.take().pop().expect("captured");

        // Inject a corrupt reminder-delivery command receipt directly into the inbox.
        let stream = StreamKey::from_slice(b"acct-corrupt");
        let cmd = dispatch.token().command_id();
        let mut id = [0u8; 32];
        id[8..16].copy_from_slice(&cmd.generation().get().get().to_be_bytes());
        id[16..].copy_from_slice(&cmd.discriminator().get().to_be_bytes());
        let mut digest = Sha256::new();
        digest.update(b"bombay/durable/reminder-delivery/v1\0");
        digest.update((stream.as_bytes().len() as u64).to_be_bytes());
        digest.update(stream.as_bytes());
        digest.update(id);
        digest.update(dispatch.original());
        let key = CommandKey {
            id,
            fingerprint: digest.finalize().into(),
        };
        let bad_frame = wire::encode_frame(
            SchemaVersion::INITIAL,
            &EventType::from_static_str("bombay.durable.reminder-delivery-result"),
            &Payload::from_bytes(Bytes::from_static(&[99])).expect("bad decision byte"),
            Some(
                &mnesis_store::Metadata::from_bytes(Bytes::copy_from_slice(dispatch.original()))
                    .expect("meta"),
            ),
        )
        .expect("encode bad frame");
        let bad_outcome = CommandOutcome {
            schema: SchemaVersion::INITIAL,
            payload: Payload::from_bytes(bad_frame.value).expect("payload"),
        };
        let head = stream_head(&store, &stream).await;
        let commit = store
            .raw()
            .commit_command(
                &stream,
                CommandWrite {
                    epoch: epoch(1).get(),
                    expected: head,
                    events: None,
                    recording: Recording::Record {
                        key,
                        outcome: bad_outcome,
                    },
                },
            )
            .await
            .expect("write corrupt receipt");
        assert!(matches!(commit, CommandCommit::Committed(_)));

        let load_err = reminders
            .load_record(dispatch.key())
            .await
            .expect_err("corrupt receipt must return Malformed");
        assert!(matches!(load_err, MnesisRemindersError::Malformed(_)));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem05_completed_once_payload_dropped_and_reloaded_reverse_duplicate_batch() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-dup-batch");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        // Single event batch upserts the same reminder ID twice; second payload wins.
        entity
            .handle_with_reminders(
                Arm(1),
                &[
                    once_draft(b"same", 1_000, b"first-overwritten"),
                    once_draft(b"same", 1_000, b"second-surviving"),
                ],
            )
            .await
            .expect("commit duplicate-id batch");

        let bridge = Arc::new(EntityReminderBridge::new(
            app.entity::<BillingAccount, _>("acct-dup-batch"),
        ));
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&bridge));
        let report = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("deliver surviving upsert");
        assert_eq!(report.consumed, 1);

        // Now completed (cached payload dropped): load_record reloads from event_version in reverse!
        let key = OwnedReminderKey::new(scope, b"same".as_slice());
        let snap = reminders
            .load_record(&key)
            .await
            .expect("reload completed record");
        let rec = snap.record().expect("record present");
        assert_eq!(rec.head().generation(), rem_gen(2));
        assert_eq!(
            rec.head().progress(),
            &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
        );
        assert_eq!(rec.payload(), b"second-surviving");
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

// =============================================================================
// REM-06: Cancel, Reschedule, Passivation, CAS Retry & Race Stress
// =============================================================================

#[tokio::test]
async fn rem06_cancel_while_claimed_refuses_deliver_and_consumption() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-cancel");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"c1", 1_000, b"p")])
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim");
        assert_eq!(claim_rep.claimed, 1);
        let dispatch = capture.take().pop().expect("captured");
        let c1_key = OwnedReminderKey::new(scope, b"c1".as_slice());
        let cons_proposal =
            build_consumption_proposal_for_claimed(&reminders, &c1_key, epoch(1)).await;

        // Cancel while claimed!
        entity
            .handle_with_reminders(Arm(1), &[ReminderDraft::cancel(b"c1".as_slice())])
            .await
            .expect("cancel");

        let err = entity
            .deliver_reminder(&dispatch, ApplyTick("should-not-run".to_owned()))
            .await
            .expect_err("cancelled reminder must be refused before handle");
        assert!(matches!(
            err,
            EntityError::ReminderRefused(ReminderRefusal::Absent)
        ));
        let cons_res = reminders
            .commit_consumption(&cons_proposal)
            .await
            .expect("commit_consumption after cancel");
        assert_eq!(cons_res, ReminderCommit::Refused(ReminderRefusal::Absent));
        assert_eq!(
            entity.state().await.expect("state").ticks,
            Vec::<String>::new()
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_reschedule_while_claimed_generation_bump_refuses_stale_delivery() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-resched");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 1_000, b"gen1")])
            .await
            .expect("schedule gen1");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim gen1");
        assert_eq!(claim_rep.claimed, 1);
        let stale_dispatch = capture.take().pop().expect("gen1 dispatch");

        // Reschedule while claimed (bumps generation to 2, due at 5_000).
        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"r", 5_000, b"gen2")])
            .await
            .expect("reschedule gen2");

        let err = entity
            .deliver_reminder(&stale_dispatch, ApplyTick("stale-gen1".to_owned()))
            .await
            .expect_err("rescheduled gen1 must be refused before handle");
        assert!(matches!(
            err,
            EntityError::ReminderRefused(ReminderRefusal::StaleDelivery)
        ));
        assert_eq!(
            entity.state().await.expect("state").ticks,
            Vec::<String>::new()
        );

        // Now gen2 delivers cleanly at t=5_000!
        let bridge = Arc::new(EntityReminderBridge::new(
            app.entity::<BillingAccount, _>("acct-resched"),
        ));
        let live_dispatcher =
            ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&bridge));
        let report = live_dispatcher
            .drain_scope(&scope, epoch(1), ts(5_000))
            .await
            .expect("deliver gen2");
        assert_eq!(report.claimed, 1);
        assert_eq!(report.consumed, 1);
        assert_eq!(
            entity.state().await.expect("state").ticks,
            vec!["r:g2:s0:gen2".to_owned()]
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_passivation_writer_not_active_and_on_demand_rehydration() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-passivate");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"wake", 1_000, b"alarm")])
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim at epoch 1");
        assert_eq!(claim_rep.claimed, 1);
        let dispatch = capture.take().pop().expect("captured");

        // Passivate entity before delivery.
        entity.retire().await.expect("retire");

        // Bare deliver_reminder refuses with WriterNotActive and does NOT bump epoch.
        let err = entity
            .deliver_reminder(&dispatch, ApplyTick("cold".to_owned()))
            .await
            .expect_err("cold entity must refuse bare deliver_reminder");
        assert!(matches!(
            err,
            EntityError::WriterNotActive { observed } if observed == epoch(1)
        ));
        assert_eq!(
            stream_epoch(&store, &StreamKey::from_slice(b"acct-passivate")).await,
            Some(epoch(1).get())
        );

        // Wake via activate(), adopt via drain_scope, and deliver cleanly!
        let epoch2 = entity.activate().await.expect("activate");
        assert_eq!(epoch2, epoch(2));
        let bridge = Arc::new(EntityReminderBridge::new(
            app.entity::<BillingAccount, _>("acct-passivate"),
        ));
        let live_dispatcher =
            ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&bridge));
        let report = live_dispatcher
            .drain_scope(&scope, epoch2, ts(1_000))
            .await
            .expect("adopt and deliver");
        assert_eq!(report.adopted, 1);
        assert_eq!(report.consumed, 1);
        assert_eq!(
            entity.state().await.expect("state").ticks,
            vec!["wake:g1:s0:alarm".to_owned()]
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

async fn build_claim_proposal(
    reminders: &MnesisReminders<FaultInbox>,
    scope: &OwnedStreamScope,
    key: &OwnedReminderKey,
) -> ReminderClaimProposal {
    let snap = reminders.load_record(key).await.expect("load");
    let rec = snap.record().expect("record");
    let horizon = snap.horizon().expect("horizon");
    let machine = ReminderScheduleMachine::new(key.as_key(), epoch(1));
    let ReminderDecision::Write(update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(epoch(1))),
            &rec.head().as_head(),
            ts(1_000),
            &horizon.as_window(),
        )
        .expect("poll")
    else {
        panic!("expected Write");
    };
    ReminderClaimProposal::from_update(update, rec.payload())
}

#[tokio::test]
async fn rem06_cas_retry_revalidation_under_injected_conflict_and_stale_policy() {
    within(async {
        let fault = FaultInbox::new();
        let store = Store::new(fault.clone());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-cas");
        let scope = entity.reminder_scope();
        let reminders = app.reminders_for::<BillingAccount, _>();

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"cas-r", 1_000, b"body")])
            .await
            .expect("schedule");
        let key = OwnedReminderKey::new(scope.clone(), b"cas-r".as_slice());

        // Case 1: StalePolicy where gen(1) is expired during commit -> retry revalidates and refuses!
        let proposal = build_claim_proposal(&reminders, &scope, &key).await;
        fault.arm_slot_fault(CommitFault::StalePolicyAdvance {
            policy: encode_policy_bytes(2, 1),
        });
        let expired_res = reminders
            .commit_claim(&proposal)
            .await
            .expect("stale policy retry");
        assert!(matches!(
            expired_res,
            ReminderCommit::Refused(ReminderRefusal::ProposedGenerationIneligible { .. })
        ));
        assert_eq!(fault.slot_commits_seen(), 1);

        // Case 2: Benign ConflictOnce succeeds on retry after revalidating against fresh policy/head.
        let proposal2 = build_claim_proposal(&reminders, &scope, &key).await;
        fault.arm_slot_fault(CommitFault::ConflictOnce { actual: None });
        let applied = reminders
            .commit_claim(&proposal2)
            .await
            .expect("benign conflict retry succeeds");
        assert_eq!(applied, ReminderCommit::Applied);
        assert_eq!(fault.slot_commits_seen(), 3);

        // Case 3: Interleaved Cancel inside Conflict -> retry re-scans and refuses as Absent!
        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"cas-cancel", 1_000, b"body")])
            .await
            .expect("schedule cancel target");
        let key_c = OwnedReminderKey::new(scope.clone(), b"cas-cancel".as_slice());
        let proposal_c = build_claim_proposal(&reminders, &scope, &key_c).await;
        let entity_clone = app.entity::<BillingAccount, _>("acct-cas");
        let hook_fired = Arc::new(AtomicBool::new(false));
        let hook_flag = Arc::clone(&hook_fired);
        let commits_before = fault.slot_commits_seen();
        fault.arm_async_conflict_hook(move || async move {
            entity_clone
                .handle_with_reminders(Arm(1), &[ReminderDraft::cancel(b"cas-cancel".as_slice())])
                .await
                .expect("interleaved cancel inside Conflict");
            hook_flag.store(true, Ordering::Release);
        });
        let cancel_res = reminders
            .commit_claim(&proposal_c)
            .await
            .expect("revalidated cancel after Conflict");
        assert!(hook_fired.load(Ordering::Acquire));
        assert_eq!(cancel_res, ReminderCommit::Refused(ReminderRefusal::Absent));
        assert_eq!(fault.slot_commits_seen(), commits_before + 1);

        // Case 4: Domain rejection settles occurrence cleanly via ReminderDispatcher.
        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"rej", 1_000, b"reject-me")])
            .await
            .expect("schedule reject");
        let reject_bridge = Arc::new(
            EntityReminderBridge::new(app.entity::<BillingAccount, _>("acct-cas")).with_rejection(),
        );
        let dispatcher =
            ReminderDispatcher::standard(Arc::new(reminders.clone()), Arc::clone(&reject_bridge));
        let rej_report = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("drain reject");
        assert!(rej_report.rejected >= 1);
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_concurrent_cancel_reschedule_and_delivery_race_stress() {
    within(async {
        let app = Arc::new(
            App::new()
                .store(InMemoryStore::new())
                .actor(BillingAccount)
                .start()
                .await
                .expect("start stress app"),
        );
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());
        let mut tasks = tokio::task::JoinSet::new();

        for idx in 0..6u64 {
            let app = Arc::clone(&app);
            let reminders = Arc::clone(&reminders);
            tasks.spawn(async move {
                let entity_id = format!("stress-{idx}");
                let entity = app.entity::<BillingAccount, _>(entity_id.clone());
                let scope = entity.reminder_scope();
                let current_epoch = entity.activate().await.expect("activate");

                for round in 0..8u64 {
                    let rem_id = format!("r-{round}");
                    entity
                        .handle_with_reminders(
                            Arm(1),
                            &[once_draft(rem_id.as_bytes(), 1_000 + round * 10, b"v1")],
                        )
                        .await
                        .expect("schedule");
                }

                let bridge = Arc::new(EntityReminderBridge::new(
                    app.entity::<BillingAccount, _>(entity_id.clone()),
                ));
                let dispatcher = ReminderDispatcher::new(
                    Arc::clone(&reminders),
                    Arc::clone(&bridge),
                    ReminderDispatcherConfig::standard(),
                );

                // Race dispatcher drains against concurrent cancels and reschedules.
                let drain_disp = dispatcher.clone();
                let drain_scope = scope.clone();
                let drainer = tokio::spawn(async move {
                    for step in 0..6u64 {
                        let report = drain_disp
                            .drain_scope(&drain_scope, current_epoch, ts(2_000 + step * 100))
                            .await
                            .expect("drain");
                        assert_eq!(report.failures.len(), 0);
                    }
                });
                let mutator = tokio::spawn(async move {
                    for round in (0..8u64).step_by(2) {
                        let rem_id = format!("r-{round}");
                        let _ = entity
                            .handle_with_reminders(
                                Arm(1),
                                &[ReminderDraft::cancel(rem_id.as_bytes())],
                            )
                            .await
                            .expect("cancel");
                    }
                    for round in (1..8u64).step_by(2) {
                        let rem_id = format!("r-{round}");
                        let _ = entity
                            .handle_with_reminders(
                                Arm(1),
                                &[once_draft(rem_id.as_bytes(), 2_200, b"v2")],
                            )
                            .await
                            .expect("reschedule");
                    }
                });
                drainer.await.expect("drainer");
                mutator.await.expect("mutator");

                // Final drain settles all remaining live reminders.
                let final_report = dispatcher
                    .drain_scope(&scope, current_epoch, ts(5_000))
                    .await
                    .expect("final drain");
                assert_eq!(final_report.failures.len(), 0);

                let state = app
                    .entity::<BillingAccount, _>(entity_id)
                    .state()
                    .await
                    .expect("final state");
                // Zero duplicate executions of any exact (reminder, generation, sequence)!
                let unique: BTreeSet<&String> = state.ticks.iter().collect();
                assert_eq!(unique.len(), state.ticks.len());
            });
        }

        while let Some(res) = tasks.join_next().await {
            res.expect("stress task succeeded");
        }
        Arc::try_unwrap(app)
            .expect("unique app")
            .shutdown()
            .await
            .expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_fault_injected_uncertain_delivery_and_slot_commit_preserve_law2() {
    within(async {
        let fault = FaultInbox::new();
        let app = App::new()
            .store(fault.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-uncertain");
        let scope = entity.reminder_scope();
        let reminders = Arc::new(app.reminders_for::<BillingAccount, _>());

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"u1", 1_000, b"p")])
            .await
            .expect("schedule");
        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher = ReminderDispatcher::standard(Arc::clone(&reminders), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("claim");
        assert_eq!(claim_rep.claimed, 1);
        let dispatch = capture.take().pop().expect("captured");

        // Inject uncertain store error on deliver_reminder -> surfaces EntityError::UncertainReminder.
        fault.arm_delivery_fault(CommitFault::UncertainStoreError);
        let err = entity
            .deliver_reminder(&dispatch, ApplyTick("uncertain".to_owned()))
            .await
            .expect_err("uncertain commit");
        assert!(matches!(
            err,
            EntityError::UncertainReminder { ref token, cause: Uncertainty::Store(_) }
                if token.as_ref() == dispatch.token()
        ));

        // Claim remained intact, so retry delivers cleanly!
        let retry = entity
            .deliver_reminder(&dispatch, ApplyTick("recovered".to_owned()))
            .await
            .expect("retry after uncertain");
        assert!(matches!(retry, Handled::Decided(Decision::Changed(_))));

        // Inject uncertain store error on slot commit -> surfaces MnesisRemindersError::Commit.
        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"u2", 1_000, b"p2")])
            .await
            .expect("schedule u2");
        fault.arm_slot_fault(CommitFault::UncertainStoreError);
        let report = dispatcher
            .drain_scope(&scope, epoch(1), ts(1_000))
            .await
            .expect("drain catches per-item store write error");
        assert_eq!(report.uncertain, 1);
        assert_eq!(report.failures.len(), 1);
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_defect_inversion_canonical_bytes_mismatch_and_contradictory_store_replies() {
    within(async {
        let fault = FaultInbox::new();
        let app = App::new()
            .store(fault.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-defects");
        let scope = entity.reminder_scope();
        let reminders = app.reminders_for::<BillingAccount, _>();

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"d1", 1_000, b"real-payload")])
            .await
            .expect("schedule");
        let key = OwnedReminderKey::new(scope.clone(), b"d1".as_slice());
        let snap = reminders.load_record(&key).await.expect("load");
        let rec = snap.record().expect("record");
        let horizon = snap.horizon().expect("horizon");
        let machine = ReminderScheduleMachine::new(key.as_key(), epoch(1));

        // Defect inversion 1: tampered First claim payload rejected as ConflictingCommandBytes!
        let ReminderDecision::Write(update_bad) = machine
            .poll(
                ReminderAuthority::new(scope.as_scope(), Some(epoch(1))),
                &rec.head().as_head(),
                ts(1_000),
                &horizon.as_window(),
            )
            .expect("poll")
        else {
            panic!("expected Write");
        };
        let tampered_proposal = ReminderClaimProposal::from_update(update_bad, b"tampered-payload");
        let tampered_res = reminders
            .commit_claim(&tampered_proposal)
            .await
            .expect("tampered claim check");
        assert_eq!(
            tampered_res,
            ReminderCommit::Refused(ReminderRefusal::ConflictingCommandBytes)
        );

        // Build honest proposal to test contradictory store replies.
        let ReminderDecision::Write(update_good) = machine
            .poll(
                ReminderAuthority::new(scope.as_scope(), Some(epoch(1))),
                &rec.head().as_head(),
                ts(1_000),
                &horizon.as_window(),
            )
            .expect("poll")
        else {
            panic!("expected Write");
        };
        let good_proposal = ReminderClaimProposal::from_update(update_good, rec.payload());

        // Defect inversion 2: contradictory Conflict(actual == expected) -> Malformed.
        fault.arm_slot_fault(CommitFault::ContradictoryConflictSameActual);
        let conflict_res = reminders.commit_claim(&good_proposal).await;
        assert!(matches!(
            conflict_res,
            Err(MnesisRemindersError::Malformed(_))
        ));

        // Defect inversion 3: contradictory StaleAuthority(same epoch) -> Malformed.
        fault.arm_slot_fault(CommitFault::StaleAuthorityWithSameEpoch);
        let stale_auth_res = reminders.commit_claim(&good_proposal).await;
        assert!(matches!(
            stale_auth_res,
            Err(MnesisRemindersError::Malformed(_))
        ));

        // Defect inversion 4: StalePolicy with unchanged revision -> Malformed.
        fault.arm_slot_fault(CommitFault::StalePolicyUnchangedRevision);
        let stale_pol_res = reminders.commit_claim(&good_proposal).await;
        assert!(matches!(
            stale_pol_res,
            Err(MnesisRemindersError::Malformed(_))
        ));

        // Defect inversion 5: HeadRegressed -> HeadRegressed error.
        fault.arm_slot_fault(CommitFault::HeadRegressed { actual: None });
        let regressed_res = reminders.commit_claim(&good_proposal).await;
        assert!(matches!(
            regressed_res,
            Err(MnesisRemindersError::HeadRegressed { .. })
        ));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem02_load_actionable_pagination_global_next_due_and_cache_eviction() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let e1 = app.entity::<BillingAccount, _>("acct-page-1");
        let e2 = app.entity::<BillingAccount, _>("acct-page-2");
        let scope1 = e1.reminder_scope();
        let scope2 = e2.reminder_scope();

        // Key "a-future" sorts BEFORE due keys "b-due" and "c-due", with an earlier future deadline (2_500)
        // than "d-later" (9_000). Page 2 (`after = Some("b-due")`) must STILL report next_due = 2_500!
        e1.handle_with_reminders(
            Arm(1),
            &[
                once_draft(b"a-future", 2_500, b"fut"),
                once_draft(b"b-due", 1_000, b"d1"),
                once_draft(b"c-due", 1_100, b"d2"),
                once_draft(b"d-later", 9_000, b"lat"),
            ],
        )
        .await
        .expect("schedule e1");
        e2.handle_with_reminders(Arm(1), &[once_draft(b"z", 1_000, b"z1")])
            .await
            .expect("schedule e2");

        // Capacity = 1 forces cache eviction between scope1 and scope2.
        let tiny =
            MnesisReminders::with_cache_capacity(store, ReminderStreamAddressing::Dedicated, 1);
        let page1 = tiny
            .load_actionable(&scope1, ts(1_500), None, batch_limit(1))
            .await
            .expect("page 1");
        assert_eq!(page1.records().len(), 1);
        assert_eq!(page1.records()[0].head().key().id(), b"b-due");
        assert_eq!(page1.next_due(), Some(ts(2_500)));
        let cursor1 = page1.next_cursor().expect("cursor 1").clone();
        assert_eq!(cursor1.id(), b"b-due");

        // Load scope2 to evict scope1 from the 1-entry cache, then load scope1 page 2.
        let s2_page = tiny
            .load_actionable(&scope2, ts(1_500), None, batch_limit(4))
            .await
            .expect("scope 2");
        assert_eq!(s2_page.records().len(), 1);
        assert_eq!(s2_page.records()[0].head().generation(), rem_gen(1));

        let page2 = tiny
            .load_actionable(&scope1, ts(1_500), Some(&cursor1), batch_limit(1))
            .await
            .expect("page 2 after eviction");
        assert_eq!(page2.records().len(), 1);
        assert_eq!(page2.records()[0].head().key().id(), b"c-due");
        assert_eq!(page2.records()[0].head().generation(), rem_gen(3));
        assert_eq!(page2.next_due(), Some(ts(2_500)));
        assert!(page2.next_cursor().is_none());
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem03_activate_preserves_quarantined_state_on_repeated_calls() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let stream = StreamKey::from_slice(b"acct-quarantined");
        let bad_env = pending_envelope(Version::INITIAL)
            .event_type("BillingEvent")
            .payload(Bytes::from_static(b"{not-valid-json"))
            .schema_version(SchemaVersion::INITIAL)
            .build()
            .expect("build corrupt envelope");
        let _pos = store
            .raw()
            .append(&stream, None, PendingBatch::from_parts(&bad_env, &[]))
            .await
            .expect("append corrupt event");
        let policy_change = store
            .raw()
            .compare_policy(&stream, None, encode_policy_bytes(1, 0))
            .await
            .expect("open policy");
        assert!(matches!(policy_change, PolicyChange::Applied(_)));

        let app = App::new()
            .store(store)
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-quarantined");

        let first = entity
            .activate()
            .await
            .expect_err("first activate quarantines");
        assert!(matches!(
            first,
            EntityError::Store(ref res) if matches!(res.as_ref(), Resolution::Quarantined(_))
        ));
        let second = entity
            .activate()
            .await
            .expect_err("second activate must stay quarantined");
        assert!(matches!(
            second,
            EntityError::Store(ref res) if matches!(res.as_ref(), Resolution::Quarantined(_))
        ));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn rem06_defect_inversion_schedule_mismatched_claim_refused_without_bricking() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-bad-claim");
        let scope = entity.reminder_scope();
        let reminders = app.reminders_for::<BillingAccount, _>();

        entity
            .handle_with_reminders(Arm(1), &[once_draft(b"once", 1_000, b"body")])
            .await
            .expect("schedule");

        let once_key = OwnedReminderKey::new(scope.clone(), b"once".as_slice());
        let horizon = OwnedReminderHorizon::new(scope.clone(), cmd_gen(1), None).expect("horizon");
        let authority = ReminderAuthority::new(scope.as_scope(), Some(epoch(1)));
        let window = horizon.as_window();
        let once_machine = ReminderScheduleMachine::new(once_key.as_key(), epoch(1));

        // 1. Mismatched First claim with through=5 on persisted Once row -> refused, scope stays healthy!
        let fake_periodic = ReminderSchedule::Periodic {
            first: ts(1_000),
            interval_ms: NonZeroU64::new(100).expect("non-zero"),
            catch_up: CatchUpPolicy::SkipMissed,
        };
        let fake_periodic_head =
            OwnedReminderHead::scheduled(once_key.clone(), rem_gen(1), fake_periodic)
                .expect("fake head");
        let ReminderDecision::Write(bad_through_upd) = once_machine
            .poll(authority, &fake_periodic_head.as_head(), ts(1_500), &window)
            .expect("poll fake periodic")
        else {
            panic!("expected Write");
        };
        let bad_through_prop = ReminderClaimProposal::from_update(bad_through_upd, b"body");
        let bad_through_res = reminders
            .commit_claim(&bad_through_prop)
            .await
            .expect("commit bad through");
        assert_eq!(
            bad_through_res,
            ReminderCommit::Refused(ReminderRefusal::SupersededWrite)
        );

        // 2. Mismatched First claim with forged due=9_999 on persisted Once { due: 1_000 } -> refused!
        let fake_due_head = OwnedReminderHead::scheduled(
            once_key.clone(),
            rem_gen(1),
            ReminderSchedule::Once { due: ts(9_999) },
        )
        .expect("fake due head");
        let ReminderDecision::Write(bad_due_upd) = once_machine
            .poll(authority, &fake_due_head.as_head(), ts(9_999), &window)
            .expect("poll fake due")
        else {
            panic!("expected Write");
        };
        let bad_due_prop = ReminderClaimProposal::from_update(bad_due_upd, b"body");
        let bad_due_res = reminders
            .commit_claim(&bad_due_prop)
            .await
            .expect("commit bad due");
        assert_eq!(
            bad_due_res,
            ReminderCommit::Refused(ReminderRefusal::SupersededWrite)
        );

        let still_ok = reminders
            .load_record(&once_key)
            .await
            .expect("scope unbricked");
        assert!(still_ok.record().is_some());
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

fn build_forged_consumption(
    key: &OwnedReminderKey,
    generation: ReminderGeneration,
    forged_schedule: ReminderSchedule,
    claim: &OwnedReminderClaim,
    horizon: &OwnedReminderHorizon,
) -> ReminderConsumptionProposal {
    let scope = key.scope();
    let authority = ReminderAuthority::new(scope.as_scope(), Some(epoch(1)));
    let window = horizon.as_window();
    let forged_head = OwnedReminderHead::restore(
        key.clone(),
        generation,
        forged_schedule,
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(
                claim.pending().sequence(),
                claim.pending().through(),
                claim.pending().command_generation(),
                claim.pending().epoch(),
            ),
            claim.original(),
        )),
    )
    .expect("forged claimed head");
    let machine = ReminderScheduleMachine::new(key.as_key(), epoch(1));
    let ReminderDecision::Dispatch { delivery, original } = machine
        .poll(authority, &forged_head.as_head(), ts(3_000), &window)
        .expect("poll forged claimed")
    else {
        panic!("expected Dispatch");
    };
    let dkey = delivery.token().deduplication_key();
    let fence = window
        .classify_scoped::<()>(&dkey, original, DeduplicationLookup::Missing(dkey))
        .expect("fence");
    ReminderConsumptionProposal::from_consumption(
        machine
            .consume(
                authority,
                ReminderLookup::Loaded(forged_head.as_head()),
                &delivery,
                &fence,
            )
            .expect("forged consumption"),
    )
}

#[tokio::test]
async fn rem06_defect_inversion_schedule_mismatched_consumption_refused_without_bricking() {
    within(async {
        let app = App::new()
            .store(InMemoryStore::new())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<BillingAccount, _>("acct-bad-cons");
        let scope = entity.reminder_scope();
        let reminders = app.reminders_for::<BillingAccount, _>();

        entity
            .handle_with_reminders(
                Arm(1),
                &[
                    once_draft(b"once", 1_000, b"body"),
                    periodic_draft(
                        b"bounded",
                        1_000,
                        1_000,
                        CatchUpPolicy::BoundedReplay {
                            max_ticks: NonZeroUsize::new(3).expect("non-zero"),
                        },
                        b"tick",
                    ),
                ],
            )
            .await
            .expect("schedule");

        let capture = Arc::new(CaptureOnlyDelivery::new());
        let dispatcher =
            ReminderDispatcher::standard(Arc::new(reminders.clone()), Arc::clone(&capture));
        let claim_rep = dispatcher
            .drain_scope(&scope, epoch(1), ts(3_000))
            .await
            .expect("claim both");
        assert_eq!(claim_rep.claimed, 2);

        let horizon = OwnedReminderHorizon::new(scope.clone(), cmd_gen(1), None).expect("horizon");
        let once_key = OwnedReminderKey::new(scope.clone(), b"once".as_slice());
        let once_claimed = reminders
            .load_record(&once_key)
            .await
            .expect("once readable")
            .into_record()
            .expect("once record");
        let OwnedReminderProgress::Claimed(once_claim) = once_claimed.head().progress() else {
            panic!("expected claimed once");
        };
        let skip_sched = ReminderSchedule::Periodic {
            first: ts(1_000),
            interval_ms: NonZeroU64::new(1_000).expect("non-zero"),
            catch_up: CatchUpPolicy::SkipMissed,
        };
        let bad_once_cons =
            build_forged_consumption(&once_key, rem_gen(1), skip_sched, once_claim, &horizon);
        let bad_once_res = reminders
            .commit_consumption(&bad_once_cons)
            .await
            .expect("bad once consumption refused");
        assert_eq!(
            bad_once_res,
            ReminderCommit::Refused(ReminderRefusal::SupersededWrite)
        );

        let bounded_key = OwnedReminderKey::new(scope, b"bounded".as_slice());
        let bounded_claimed = reminders
            .load_record(&bounded_key)
            .await
            .expect("bounded readable")
            .into_record()
            .expect("bounded record");
        let OwnedReminderProgress::Claimed(b_claim) = bounded_claimed.head().progress() else {
            panic!("expected claimed bounded");
        };
        let bad_skip_cons =
            build_forged_consumption(&bounded_key, rem_gen(2), skip_sched, b_claim, &horizon);
        let bad_skip_res = reminders
            .commit_consumption(&bad_skip_cons)
            .await
            .expect("bad skip consumption refused");
        assert_eq!(
            bad_skip_res,
            ReminderCommit::Refused(ReminderRefusal::SupersededWrite)
        );

        let final_check = reminders
            .load_record(&bounded_key)
            .await
            .expect("scope unbricked");
        assert!(final_check.record().is_some());
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[test]
fn reminder_error_display_and_debug_format_cleanly() {
    let err: MnesisRemindersError<InMemoryStoreError> = MnesisRemindersError::WrongScope {
        deployment: Arc::from("d"),
        family: Arc::from("f"),
    };
    let rendered = format!("{err} / {err:?}");
    assert!(rendered.contains("d/f"));
}

/// Transport that records each published attempt with the epoch its relay claimed it under.
#[derive(Default)]
struct RecordingTransport {
    published: Mutex<Vec<(Vec<u8>, HostingEpoch)>>,
}

impl RecordingTransport {
    fn published(&self) -> Vec<(Vec<u8>, HostingEpoch)> {
        self.published.lock().clone()
    }
}

impl OutboxTransportPort for RecordingTransport {
    type Error = BridgeError;

    fn publish(
        &self,
        dispatch: &OutboxDispatch,
    ) -> impl Future<Output = Result<PublicationOutcome, Self::Error>> + Send {
        self.published
            .lock()
            .push((dispatch.intent().payload().to_vec(), dispatch.epoch()));
        ready(Ok(PublicationOutcome::Confirmed(
            PublicationConfirmation::RecipientCommitted,
        )))
    }
}

/// The old host's workers stop fenced by the replacement epoch and publish nothing; the
/// replacement's workers deliver each pending effect once and stop only when closed.
fn assert_failover_reports(
    old_relay: OutboxShutdownReport,
    old_dispatcher: ReminderShutdownReport,
    new_relay: OutboxShutdownReport,
    new_dispatcher: ReminderShutdownReport,
) {
    assert_eq!(
        (old_relay.reason, old_relay.published, old_relay.cycles),
        (
            OutboxShutdownReason::EpochFenced {
                observed: Some(epoch(2)),
            },
            0,
            1
        )
    );
    assert_eq!(
        (
            old_dispatcher.reason,
            old_dispatcher.consumed,
            old_dispatcher.cycles
        ),
        (
            ReminderShutdownReason::EpochFenced {
                observed: Some(epoch(2)),
            },
            0,
            1
        )
    );
    assert_eq!(
        (new_relay.reason, new_relay.published),
        (OutboxShutdownReason::Closed, 1)
    );
    assert_eq!(
        (new_dispatcher.reason, new_dispatcher.consumed),
        (ReminderShutdownReason::Closed, 1)
    );
}

/// Outbox clock reading at which the failover witness's pending entry is actionable.
const FAILOVER_OUTBOX_NOW_MS: u64 = 10_000;
/// Reminder clock reading at which the failover witness's reminder (due at 1 000 ms) is due.
const FAILOVER_REMINDER_NOW_MS: u64 = 1_500;

/// A further cycle at the replacement epoch, unfenced, finds nothing left to publish or consume
/// through the same transport, so the first cycle's delivery stays the only one.
async fn assert_replacement_drained<Outbox: OutboxPort, Reminders: ReminderPort>(
    outbox: Outbox,
    reminders: Reminders,
    transport: &Arc<RecordingTransport>,
    origin: &OwnedStreamScope,
    scope: &OwnedStreamScope,
) {
    let outbox_cycle = OutboxRelay::standard(Arc::new(outbox), Arc::clone(transport))
        .drain_origin(
            origin,
            epoch(2),
            OutboxTime::from_unix_millis(FAILOVER_OUTBOX_NOW_MS),
        )
        .await
        .expect("replacement outbox cycle");
    assert_eq!(
        (
            outbox_cycle.inspected,
            outbox_cycle.published,
            outbox_cycle.fenced,
            outbox_cycle.fenced_by
        ),
        (0, 0, 0, None)
    );
    let reminder_cycle =
        ReminderDispatcher::standard(Arc::new(reminders), Arc::new(CaptureOnlyDelivery::new()))
            .drain_scope(scope, epoch(2), ts(FAILOVER_REMINDER_NOW_MS))
            .await
            .expect("replacement reminder cycle");
    assert_eq!(
        (
            reminder_cycle.inspected,
            reminder_cycle.claimed,
            reminder_cycle.consumed,
            reminder_cycle.fenced,
            reminder_cycle.fenced_by
        ),
        (0, 0, 0, 0, None)
    );
}

/// FAIL-03: the replacement host's workers, started at its `HostingEpoch`, drain the pending
/// outbox entry and due reminder the crashed host committed, while the old host's workers stop
/// `EpochFenced`; each effect is delivered exactly once.
///
/// The old workers report `EpochFenced` rather than `Closed` because the current-thread runtime
/// polls spawned tasks in spawn order: each old worker passes its shutdown check and reaches its
/// fenced cycle before any replacement delivery the test waits on, and a worker checks `fenced_by`
/// before it next checks for shutdown. `cycles == 1` pins that precondition.
#[tokio::test(flavor = "current_thread")]
async fn fail03_replacement_workers_drain_pending_effects_once_while_old_workers_are_fenced() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let old_host = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start old host");
        let old_entity = old_host.entity::<BillingAccount, _>("acct-failover");
        let draft = OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient: OwnedStreamScope::new("local", "", b"target".as_slice()),
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            b"outbox-body".as_slice(),
        );
        old_entity
            .handle_with_outbox(Arm(1), &[draft])
            .await
            .expect("outbox commit at the old epoch");
        old_entity
            .handle_with_reminders(Arm(2), &[once_draft(b"due", 1_000, b"tick")])
            .await
            .expect("reminder commit at the old epoch");
        assert_eq!(old_entity.activate().await.expect("old writer"), epoch(1));

        let new_host = App::new()
            .store(store.clone())
            .actor(BillingAccount)
            .start()
            .await
            .expect("start replacement host");
        let new_entity = new_host.entity::<BillingAccount, _>("acct-failover");
        assert_eq!(
            new_entity.activate().await.expect("replacement writer"),
            epoch(2)
        );
        let origin = new_entity.outbox_scope();
        let scope = new_entity.reminder_scope();
        let transport = Arc::new(RecordingTransport::default());
        let old_bridge = Arc::new(EntityReminderBridge::new(old_entity));
        let new_bridge = Arc::new(EntityReminderBridge::new(new_entity));
        let outbox_clock =
            FixedOutboxClock::new(OutboxTime::from_unix_millis(FAILOVER_OUTBOX_NOW_MS));
        let reminder_clock = FixedPersistentClock::new(ts(FAILOVER_REMINDER_NOW_MS));

        let old_relay = OutboxRelay::standard(
            Arc::new(old_host.outbox_for::<BillingAccount, _>()),
            Arc::clone(&transport),
        )
        .spawn_origin(origin.clone(), epoch(1), outbox_clock.clone());
        let old_dispatcher = ReminderDispatcher::standard(
            Arc::new(old_host.reminders_for::<BillingAccount, _>()),
            Arc::clone(&old_bridge),
        )
        .spawn_scope(scope.clone(), epoch(1), reminder_clock.clone());
        let new_relay = OutboxRelay::standard(
            Arc::new(new_host.outbox_for::<BillingAccount, _>()),
            Arc::clone(&transport),
        )
        .spawn_origin(origin.clone(), epoch(2), outbox_clock);
        let new_dispatcher = ReminderDispatcher::standard(
            Arc::new(new_host.reminders_for::<BillingAccount, _>()),
            Arc::clone(&new_bridge),
        )
        .spawn_scope(scope.clone(), epoch(2), reminder_clock);

        within(async {
            while transport.published().is_empty() || new_bridge.delivered_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;

        let old_relay = old_relay.close().await.expect("old relay joins");
        let old_dispatcher = old_dispatcher.close().await.expect("old dispatcher joins");
        let new_relay = new_relay.close().await.expect("replacement relay joins");
        let new_dispatcher = new_dispatcher
            .close()
            .await
            .expect("replacement dispatcher joins");
        assert_failover_reports(old_relay, old_dispatcher, new_relay, new_dispatcher);
        assert_eq!(
            transport.published(),
            vec![(b"outbox-body".to_vec(), epoch(2))]
        );
        assert_replacement_drained(
            new_host.outbox_for::<BillingAccount, _>(),
            new_host.reminders_for::<BillingAccount, _>(),
            &transport,
            &origin,
            &scope,
        )
        .await;
        assert_eq!(transport.published().len(), 1);
        assert_eq!(new_bridge.delivered_count(), 1);
        assert_eq!(old_bridge.captured().len(), 0);
        old_host.shutdown().await.expect("shutdown old host");
        new_host
            .shutdown()
            .await
            .expect("shutdown replacement host");
    })
    .await;
}
