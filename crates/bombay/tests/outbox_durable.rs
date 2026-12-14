//! Native `mnesis-store` outbox integration, `FjallStore` crash/reopen, `OUT-01` atomic commit,
//! `OUT-05` recipient transactional deduplication, `proptest` state-machine, and defect-inversion
//! tests (`#481` Step 3).
#![cfg(feature = "durable")]

mod application_support;

use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use application_support::within;
use bombay::durable::placement::{
    Assignment, AssignmentRequest, Assignments, PlacementClaim, PlacementRead,
};
use bombay::durable::{
    Accepted, AssignedKeys, AuthorityError, CommandGeneration, Decision, DeduplicationStop,
    EntityError, Handled, Hosted, HostingEpoch, MnesisOutbox, MnesisOutboxError, Namespace,
    OutboxDelivery, OutboxStreamAddressing, PrepareError, Resolution, StoreConfig, Uncertainty,
};
use bombay::ports::identity::{DeploymentId, PrincipalAid, ProtocolName, TenantId};
use bombay::ports::outbox::{
    CommandId, ExternalEffectContract, OutboxAuthority, OutboxClaimWrite, OutboxCommit,
    OutboxDecision, OutboxDispatch, OutboxDraft, OutboxEvent, OutboxPort, OutboxProgress,
    OutboxProgressWrite, OutboxQuarantine, OutboxRecord, OutboxRefusal, OutboxRelay,
    OutboxRelayConfig, OutboxRelayMachine, OutboxRetryPolicy, OutboxTime, OutboxTransportPort,
    OwnedDeliveryToken, OwnedOutboxHead, OwnedOutboxIntent, OwnedOutboxRoute, OwnedStreamScope,
    PoisonDisposition, PriorPublication, PublicationAck, PublicationConfirmation,
    PublicationObservation, PublicationOutcome, PublicationRefusal, ReconciliationObservation,
    TerminalPoisonDisposition, UncertainPublication,
};
use bombay::prelude::*;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use bombay_durable_drivers::tempdir;
use futures_util::TryStreamExt;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandWrite, GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox, PolicyRead,
    PolicyRevision, PolicyValue,
};
use mnesis_store::wire;
use mnesis_store::{
    AppendError, EventType, Metadata, Payload, PendingBatch, RawEventStore, SchemaVersion, Store,
    StreamKey, pending_envelope,
};
use parking_lot::Mutex;
use proptest::prelude::*;
use proptest::test_runner::{Config as ProptestRunnerConfig, TestRunner};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

// =============================================================================
// Shared Test Aggregates & Helpers
// =============================================================================

#[derive(Debug, Deserialize, Serialize, DomainEvent)]
enum LedgerEvent {
    Credited(u64),
    Debited(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AccountState {
    balance: u64,
    applied: u64,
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
struct InsufficientBalance {
    balance: u64,
    requested: u64,
}

#[mnesis::aggregate(state = AccountState, error = InsufficientBalance, id = String)]
struct OriginAccount;

#[mnesis::aggregate(state = AccountState, error = InsufficientBalance, id = String)]
struct RecipientAccount;

struct Credit(u64);
struct DoubleCredit(u64, u64);
struct Debit(u64);
struct NoOpCommand;

impl Handle<Credit> for OriginAccount {
    fn handle(
        _: &AccountState,
        Credit(amount): Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<DoubleCredit, 1> for OriginAccount {
    fn handle(
        _: &AccountState,
        DoubleCredit(first, second): DoubleCredit,
    ) -> Result<Option<Events<LedgerEvent, 1>>, InsufficientBalance> {
        let mut events = Events::<LedgerEvent, 1>::new(LedgerEvent::Credited(first));
        events.add(LedgerEvent::Credited(second));
        Ok(Some(events))
    }
}

impl Handle<Debit> for OriginAccount {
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

impl Handle<NoOpCommand> for OriginAccount {
    fn handle(
        _: &AccountState,
        NoOpCommand: NoOpCommand,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(None)
    }
}

impl Handle<Credit> for RecipientAccount {
    fn handle(
        _: &AccountState,
        Credit(amount): Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(amount))))
    }
}

impl Handle<Debit> for RecipientAccount {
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

fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol name")
}

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn durable_draft(recipient: OwnedStreamScope, payload: &[u8]) -> OutboxDraft {
    OutboxDraft::new(
        OwnedOutboxRoute::Durable {
            recipient,
            acknowledgement: PublicationAck::RecipientCommitted,
        },
        payload,
    )
}

fn external_draft(dest: &[u8], contract: ExternalEffectContract, payload: &[u8]) -> OutboxDraft {
    OutboxDraft::new(
        OwnedOutboxRoute::External {
            destination: Arc::from(dest),
            contract,
        },
        payload,
    )
}

fn one_limit() -> NonZeroUsize {
    NonZeroUsize::new(1).expect("non-zero")
}

fn batch_limit(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("non-zero")
}

fn crafted_outbox_original_bytes(
    payload: &[u8],
    recipient: &OwnedStreamScope,
    draft_payload: &[u8],
) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(&(1u64).to_be_bytes());
    bytes.push(0x01);
    bytes.extend_from_slice(&(recipient.deployment().len() as u64).to_be_bytes());
    bytes.extend_from_slice(recipient.deployment().as_bytes());
    bytes.extend_from_slice(&(recipient.family().len() as u64).to_be_bytes());
    bytes.extend_from_slice(recipient.family().as_bytes());
    bytes.extend_from_slice(&(recipient.entity_id().len() as u64).to_be_bytes());
    bytes.extend_from_slice(recipient.entity_id());
    bytes.push(0x02);
    bytes.extend_from_slice(&(draft_payload.len() as u64).to_be_bytes());
    bytes.extend_from_slice(draft_payload);
    bytes
}

// =============================================================================
// Fault-Injecting PolicyInbox Wrapper (Conflict / StalePolicy / Uncertain / Inversions)
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum WrapperFault {
    None,
    AlwaysConflict,
    ConflictOnceThenApply,
    ConflictActualNoneOnceOnOutboxCommit,
    ContradictoryConflictOnOutboxCommit,
    LoseGuardedCommitReply,
    FailGuardedCommitBeforeWrite,
    AdvancePolicyOnceOnDeliveryCommit,
    AdvancePolicyOnceOnOutboxCommit,
    NonAdvancingStalePolicyOnOutboxCommit,
    HeadRegressedOnOutboxCommit,
    PreCommitSlotRaceOnOutboxCommit,
    TransferAuthorityBeforeOutboxCommit,
    /// Defect inversion: transfers authority mid-commit and ignores offered epoch in `commit_guarded`.
    TransferAuthorityAndIgnoreEpochOnOutboxCommit,
    /// Defect inversion: skips recipient deduplication by forwarding random command key on `0x03`.
    DefectDropOutboxDeliveryDedup,
    /// Simulates a wiped/regressed backend returning `(policy: None, epoch: None, head: None)`.
    RegressPolicyToEmptyOnRead,
}

struct ReadStreamPause {
    target_stream: StreamKey,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

struct FaultingInbox {
    inner: InMemoryStore,
    mode: Mutex<WrapperFault>,
    delivery_key_counter: AtomicUsize,
    read_pause: Mutex<Option<ReadStreamPause>>,
}

impl FaultingInbox {
    fn new(mode: WrapperFault) -> Self {
        Self {
            inner: InMemoryStore::new(),
            mode: Mutex::new(mode),
            delivery_key_counter: AtomicUsize::new(1),
            read_pause: Mutex::new(None),
        }
    }

    fn set_mode(&self, mode: WrapperFault) {
        *self.mode.lock() = mode;
    }

    fn take_mode(&self) -> WrapperFault {
        *self.mode.lock()
    }

    fn arm_read_stream_pause(&self, target_stream: StreamKey) -> (Arc<Notify>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        *self.read_pause.lock() = Some(ReadStreamPause {
            target_stream,
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        (entered, release)
    }

    async fn apply_outbox_commit_fault(
        &self,
        mode: WrapperFault,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: &mut GuardedWrite<'_>,
    ) -> Result<Option<GuardedCommit<InMemoryAllPos>>, AppendError<InMemoryStoreError>> {
        match mode {
            WrapperFault::AlwaysConflict => Err(AppendError::Conflict {
                stream_id: mnesis::ErrorId::from_display(stream),
                expected: write.expected,
                actual: write
                    .expected
                    .and_then(Version::next)
                    .or(Some(Version::INITIAL)),
            }),
            WrapperFault::ConflictOnceThenApply => {
                self.set_mode(WrapperFault::None);
                let next_ver = self.append_noise_event(stream, write.expected).await;
                Err(AppendError::Conflict {
                    stream_id: mnesis::ErrorId::from_display(stream),
                    expected: write.expected,
                    actual: Some(next_ver),
                })
            }
            WrapperFault::ConflictActualNoneOnceOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                let _next_ver = self.append_noise_event(stream, write.expected).await;
                Err(AppendError::Conflict {
                    stream_id: mnesis::ErrorId::from_display(stream),
                    expected: write.expected,
                    actual: None,
                })
            }
            WrapperFault::ContradictoryConflictOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                Err(AppendError::Conflict {
                    stream_id: mnesis::ErrorId::from_display(stream),
                    expected: write.expected,
                    actual: write.expected,
                })
            }
            WrapperFault::AdvancePolicyOnceOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                self.bump_policy_revision(stream, expected_policy).await?;
                Ok(None)
            }
            WrapperFault::NonAdvancingStalePolicyOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                let read = self
                    .inner
                    .read_policy(stream, Some(write.key))
                    .await
                    .map_err(AppendError::Store)?;
                Ok(Some(GuardedCommit::StalePolicy(read)))
            }
            WrapperFault::HeadRegressedOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                Ok(Some(GuardedCommit::HeadRegressed { actual: None }))
            }
            WrapperFault::PreCommitSlotRaceOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                let raced = GuardedWrite {
                    key: write.key,
                    epoch: write.epoch,
                    expected: write.expected,
                    events: None,
                    record: write.record.clone(),
                };
                let _raced_commit = self
                    .inner
                    .commit_guarded(stream, expected_policy, raced)
                    .await?;
                Ok(None)
            }
            WrapperFault::TransferAuthorityBeforeOutboxCommit => {
                self.set_mode(WrapperFault::None);
                let _transferred = self
                    .inner
                    .transfer_authority(stream, Some(write.epoch))
                    .await
                    .map_err(AppendError::Store)?;
                Ok(None)
            }
            WrapperFault::TransferAuthorityAndIgnoreEpochOnOutboxCommit => {
                self.set_mode(WrapperFault::None);
                let _transferred = self
                    .inner
                    .transfer_authority(stream, Some(write.epoch))
                    .await
                    .map_err(AppendError::Store)?;
                let read = self
                    .inner
                    .read_policy(stream, None)
                    .await
                    .map_err(AppendError::Store)?;
                if let Some(current_epoch) = read.epoch {
                    write.epoch = current_epoch;
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    async fn append_noise_event(&self, stream: &StreamKey, expected: Option<Version>) -> Version {
        let next_ver = expected.and_then(Version::next).unwrap_or(Version::INITIAL);
        let env = pending_envelope(next_ver)
            .event_type("concurrent.noise")
            .payload(Bytes::from_static(b"{}"))
            .build()
            .expect("valid noise envelope");
        let _appended = self
            .inner
            .append(stream, expected, PendingBatch::of(&env))
            .await
            .expect("inject concurrent noise event");
        next_ver
    }

    async fn bump_policy_revision(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
    ) -> Result<(), AppendError<InMemoryStoreError>> {
        if let Some(rev) = expected_policy {
            let read = self
                .inner
                .read_policy(stream, None)
                .await
                .map_err(AppendError::Store)?;
            if let Some(policy) = read.policy {
                let _advanced = self
                    .inner
                    .compare_policy(stream, Some(rev), policy.value)
                    .await
                    .map_err(AppendError::Store)?;
            }
        }
        Ok(())
    }
}

impl RawEventStore for FaultingInbox {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllPosition = InMemoryAllPos;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;

    async fn append(
        &self,
        stream_id: &StreamKey,
        expected: Option<Version>,
        events: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner.append(stream_id, expected, events).await
    }

    async fn read_stream(
        &self,
        stream_id: &StreamKey,
        from_version: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let pause = {
            let mut guard = self.read_pause.lock();
            if guard
                .as_ref()
                .is_some_and(|pending| pending.target_stream == *stream_id)
            {
                guard.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.notify_one();
            pause.release.notified().await;
        }
        self.inner.read_stream(stream_id, from_version).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        self.inner.read_all(from).await
    }
}

impl CommandInbox for FaultingInbox {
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
        if matches!(
            self.take_mode(),
            WrapperFault::DefectDropOutboxDeliveryDedup
        ) && key.id[0] == 0x03
        {
            return Ok(CommandLookup::Missing);
        }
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

impl PolicyInbox for FaultingInbox {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, Self::Error> {
        let mode = self.take_mode();
        if matches!(mode, WrapperFault::RegressPolicyToEmptyOnRead) {
            return Ok(PolicyRead {
                policy: None,
                epoch: None,
                head: None,
                command: key.map(|_| CommandLookup::Missing),
            });
        }
        let mut read = self.inner.read_policy(stream, key).await?;
        if matches!(mode, WrapperFault::DefectDropOutboxDeliveryDedup)
            && key.is_some_and(|k| k.id[0] == 0x03)
        {
            read.command = Some(CommandLookup::Missing);
        }
        Ok(read)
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
        mut write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        let current_mode = self.take_mode();
        if write.key.id[0] == 0x02
            && let Some(early) = self
                .apply_outbox_commit_fault(current_mode, stream, expected_policy, &mut write)
                .await?
        {
            return Ok(early);
        }
        match current_mode {
            WrapperFault::LoseGuardedCommitReply => {
                self.set_mode(WrapperFault::None);
                let _committed = self
                    .inner
                    .commit_guarded(stream, expected_policy, write)
                    .await?;
                return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
            }
            WrapperFault::FailGuardedCommitBeforeWrite => {
                self.set_mode(WrapperFault::None);
                return Err(AppendError::Store(InMemoryStoreError::GlobalSeqOverflow));
            }
            WrapperFault::AdvancePolicyOnceOnDeliveryCommit if write.key.id[0] == 0x03 => {
                self.set_mode(WrapperFault::None);
                self.bump_policy_revision(stream, expected_policy).await?;
            }
            WrapperFault::DefectDropOutboxDeliveryDedup if write.key.id[0] == 0x03 => {
                let seq = self.delivery_key_counter.fetch_add(1, Ordering::Relaxed) as u64;
                write.key.id[24..32].copy_from_slice(&seq.to_be_bytes());
            }
            _ => {}
        }
        self.inner
            .commit_guarded(stream, expected_policy, write)
            .await
    }
}

struct UnusedAuthority;

#[derive(Debug, thiserror::Error)]
#[error("unused test authority")]
struct UnusedAuthorityError;

impl Assignments<String> for UnusedAuthority {
    type Error = UnusedAuthorityError;

    fn reserve(
        &self,
        _: AssignmentRequest<'_, String>,
    ) -> impl Future<Output = Result<Assignment, Self::Error>> + Send {
        ready(Err(UnusedAuthorityError))
    }

    fn observe(
        &self,
        _: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Self::Error>> + Send {
        ready(Err(UnusedAuthorityError))
    }

    fn confirm(
        &self,
        _: Assignment,
        _: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Self::Error>> + Send {
        ready(Err(UnusedAuthorityError))
    }
}

// =============================================================================
// 1. Stream-Addressing Bijection Across All 4 Hosting Modes & Cross-Scope Guard
// =============================================================================

#[tokio::test]
async fn stream_addressing_dedicated_and_dedicated_family_bijection() {
    within(async {
        let recipient = OwnedStreamScope::new("prod", "recipients", b"r-1".as_slice());
        let draft = durable_draft(recipient, b"hello");

        // Mode 1: Dedicated
        let app = App::new()
            .store(Store::new(InMemoryStore::new()))
            .actor(OriginAccount)
            .start()
            .await
            .expect("start dedicated app");
        let entity = app.entity::<OriginAccount, _>("acct-1".to_owned());
        let scope = entity.outbox_scope();
        assert_eq!(
            scope,
            OwnedStreamScope::new("local", "", b"acct-1".as_slice())
        );
        let outbox = app.outbox_for::<OriginAccount, _>();
        assert_eq!(
            outbox.addressing().stream_key(&scope),
            Some(StreamKey::from_slice(b"acct-1"))
        );
        entity
            .handle_with_outbox(Credit(10), core::slice::from_ref(&draft))
            .await
            .expect("commit with outbox");
        let loaded = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(1),
                None,
                batch_limit(8),
            )
            .await
            .expect("load dedicated outbox");
        assert_eq!(loaded.records().len(), 1);
        assert_eq!(loaded.records()[0].intent().payload(), b"hello");
        app.shutdown().await.expect("shutdown dedicated app");

        // Mode 2: DedicatedFamily + cross-family read refusal
        let family = protocol_name("orders");
        let app = App::new()
            .store(Store::new(InMemoryStore::new()))
            .actor(OriginAccount.family(family.clone()))
            .start()
            .await
            .expect("start dedicated-family app");
        let entity = app.entity::<OriginAccount, _>("ord-7".to_owned());
        let scope = entity.outbox_scope();
        assert_eq!(
            scope,
            OwnedStreamScope::new("local", "orders", b"ord-7".as_slice())
        );
        let outbox = app.outbox_for::<OriginAccount, _>();
        assert_eq!(
            outbox.addressing(),
            &OutboxStreamAddressing::DedicatedFamily(family)
        );
        entity
            .handle_with_outbox(Credit(20), core::slice::from_ref(&draft))
            .await
            .expect("commit with outbox");
        let loaded = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(1),
                None,
                batch_limit(8),
            )
            .await
            .expect("load family outbox");
        assert_eq!(loaded.records().len(), 1);
        let wrong = OwnedStreamScope::new("local", "payments", b"ord-7".as_slice());
        let err = outbox
            .load_actionable(
                &wrong,
                OutboxTime::from_unix_millis(1),
                None,
                batch_limit(8),
            )
            .await
            .expect_err("wrong family rejected");
        assert!(matches!(err, MnesisOutboxError::WrongScope { .. }));
        app.shutdown().await.expect("shutdown family app");
    })
    .await;
}

#[tokio::test]
async fn stream_addressing_namespaced_bijection_and_cross_scope_commit_refusal() {
    within(async {
        let recipient = OwnedStreamScope::new("prod", "recipients", b"r-1".as_slice());
        let draft = durable_draft(recipient, b"hello");

        let ns = test_namespace("prod", "default");
        let config = StoreConfig::new(Store::new(InMemoryStore::new())).namespace(ns.clone());
        let app = App::new()
            .store(config)
            .actor(OriginAccount.family(protocol_name("billing")))
            .start()
            .await
            .expect("start namespaced app");
        let entity = app.entity::<OriginAccount, _>("inv-9".to_owned());
        let scope = entity.outbox_scope();
        assert_eq!(
            scope,
            OwnedStreamScope::new("prod", "billing", b"inv-9".as_slice())
        );
        let outbox = app.outbox_for::<OriginAccount, _>();
        let expected_ns = ns.with_family(protocol_name("billing"));
        assert_eq!(
            outbox.addressing(),
            &OutboxStreamAddressing::Namespaced(expected_ns.clone())
        );
        assert_eq!(
            outbox.addressing().stream_key(&scope),
            Some(expected_ns.stream(&bombay::entity::EntityId::new("inv-9".to_owned())))
        );
        entity
            .handle_with_outbox(Credit(30), core::slice::from_ref(&draft))
            .await
            .expect("commit namespaced outbox");
        let loaded = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(1),
                None,
                batch_limit(8),
            )
            .await
            .expect("load namespaced outbox");
        assert_eq!(loaded.records().len(), 1);

        let wrong_token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("staging", "billing", b"inv-9".as_slice()),
            loaded.records()[0].intent().token().origin_command(),
            0,
        );
        let wrong_intent = OwnedOutboxIntent::new(
            wrong_token.clone(),
            loaded.records()[0].intent().route().clone(),
            b"x".as_slice(),
        );
        let head = OwnedOutboxHead::ready(wrong_token, epoch(1));
        let auth = OutboxAuthority::new(
            wrong_intent.token().origin_scope().as_scope(),
            Some(epoch(1)),
        );
        let OutboxDecision::Claim(claim) =
            OutboxRelayMachine::new(&wrong_intent.as_intent(), epoch(1))
                .decide(
                    auth,
                    &head.as_head(),
                    OutboxEvent::Claim {
                        now: OutboxTime::from_unix_millis(1),
                    },
                )
                .expect("valid claim decision")
        else {
            panic!("expected claim decision");
        };
        let commit = outbox
            .commit_claim(&OutboxClaimWrite::from_claim(claim, 0))
            .await
            .expect("scope check is authoritative refusal");
        assert_eq!(
            commit,
            OutboxCommit::Refused(OutboxRefusal::WrongAuthorityScope)
        );
        app.shutdown().await.expect("shutdown namespaced app");
    })
    .await;
}

#[tokio::test]
async fn stream_addressing_assigned_existing_bijection() {
    within(async {
        let ns = test_namespace("prod", "legacy");
        let config = StoreConfig::new(Store::new(InMemoryStore::new())).assigned(
            ns,
            UnusedAuthority,
            AssignedKeys::Existing,
        );
        let app = App::new()
            .store(config)
            .actor(OriginAccount)
            .start()
            .await
            .expect("start assigned-existing app");
        let entity = app.entity::<OriginAccount, _>("raw-stream-42".to_owned());
        let scope = entity.outbox_scope();
        assert_eq!(
            scope,
            OwnedStreamScope::new("prod", "legacy", b"raw-stream-42".as_slice())
        );
        let outbox = app.outbox_for::<OriginAccount, _>();
        assert_eq!(
            outbox.addressing(),
            &OutboxStreamAddressing::AssignedExisting {
                deployment: DeploymentId::try_from(Box::<str>::from("prod")).expect("dep"),
                family: protocol_name("legacy"),
            }
        );
        assert_eq!(
            outbox.addressing().stream_key(&scope),
            Some(StreamKey::from_slice(b"raw-stream-42"))
        );
        app.shutdown()
            .await
            .expect("shutdown assigned-existing app");
    })
    .await;
}

// =============================================================================
// 2. OUT-01 Atomic Intent Persistence (InMemory + Metadata Discrimination)
// =============================================================================

#[tokio::test]
async fn out01_multi_event_and_idempotency() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<OriginAccount, _>("acct-out01-a".to_owned());
        let outbox = app.outbox_for::<OriginAccount, _>();
        let origin_scope = entity.outbox_scope();
        let recipient = OwnedStreamScope::new("local", "", b"dest-1".as_slice());

        assert_eq!(entity.hosting_epoch().await.expect("cold epoch"), None);

        let drafts = vec![
            durable_draft(recipient.clone(), b"first-payload"),
            external_draft(
                b"https://hooks.example/pay",
                ExternalEffectContract::Reconciled,
                b"second-payload",
            ),
        ];
        let cmd_id = entity.issue_command_id().await.expect("issue id");
        let first = entity
            .handle_with_id_and_outbox(cmd_id, b"req-1", DoubleCredit(10, 15), &drafts)
            .await
            .expect("commit multi-event batch");
        assert_eq!(
            first,
            Handled::Decided(Decision::Changed(AccountState {
                balance: 25,
                applied: 2,
            }))
        );
        assert_eq!(
            entity.hosting_epoch().await.expect("active epoch"),
            Some(epoch(1))
        );

        let stream = outbox
            .addressing()
            .stream_key(&origin_scope)
            .expect("stream");
        let events = store
            .raw()
            .read_stream(&stream, Version::INITIAL)
            .await
            .expect("read stream")
            .try_collect::<Vec<_>>()
            .await
            .expect("collect events");
        assert_eq!(events.len(), 2);
        assert!(events[0].metadata().is_none());
        assert!(events[1].metadata().is_some());

        let loaded = outbox
            .load_actionable(
                &origin_scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect("load actionable");
        assert_eq!(loaded.authority_epoch(), Some(epoch(1)));
        assert_eq!(loaded.records().len(), 2);
        assert_eq!(loaded.records()[0].intent().token().ordinal(), 0);
        assert_eq!(loaded.records()[0].intent().payload(), b"first-payload");
        assert_eq!(loaded.records()[1].intent().token().ordinal(), 1);
        assert_eq!(loaded.records()[1].intent().payload(), b"second-payload");

        let retry = entity
            .handle_with_id_and_outbox(cmd_id, b"req-1", DoubleCredit(10, 15), &drafts)
            .await
            .expect("idempotent replay");
        assert!(matches!(
            retry,
            Handled::Recorded(recorded) if recorded.accepted == Accepted::Changed(())
        ));
        entity.retire().await.expect("retire origin");
        assert_eq!(entity.hosting_epoch().await.expect("retired epoch"), None);
        app.shutdown().await.expect("shutdown app");
    })
    .await;
}

#[tokio::test]
async fn out01_domain_separation_and_draft_conflict_refusal() {
    within(async {
        let app = App::new()
            .store(Store::new(InMemoryStore::new()))
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<OriginAccount, _>("acct-out01-sep".to_owned());
        let recipient = OwnedStreamScope::new("local", "", b"dest-1".as_slice());

        let cmd_id = entity.issue_command_id().await.expect("issue id");
        entity
            .handle_with_id_and_outbox(
                cmd_id,
                b"req-1",
                Credit(10),
                &[durable_draft(recipient.clone(), b"orig")],
            )
            .await
            .expect("commit with outbox");

        let conflict = entity
            .handle_with_id_and_outbox(
                cmd_id,
                b"req-1",
                Credit(10),
                &[durable_draft(recipient.clone(), b"tampered")],
            )
            .await
            .expect_err("altered drafts must conflict");
        assert!(matches!(
            conflict,
            EntityError::Store(res) if matches!(*res, Resolution::Retention(DeduplicationStop::ConflictingPayload))
        ));

        let plain_conflict = entity
            .handle_with_id(cmd_id, b"req-1", Credit(1))
            .await
            .expect_err("plain command must conflict with outbox command");
        assert!(matches!(
            plain_conflict,
            EntityError::Store(res) if matches!(*res, Resolution::Retention(DeduplicationStop::ConflictingPayload))
        ));

        let crafted_id = entity.issue_command_id().await.expect("issue crafted id");
        let single_draft = vec![durable_draft(recipient.clone(), b"abc")];
        let crafted_bytes = crafted_outbox_original_bytes(b"req-x", &recipient, b"abc");
        entity
            .handle_with_id(crafted_id, &crafted_bytes, Credit(1))
            .await
            .expect("commit crafted plain payload");
        let crafted_collision = entity
            .handle_with_id_and_outbox(crafted_id, b"req-x", Credit(1), &single_draft)
            .await
            .expect_err("crafted plain bytes must still conflict with outbox domain");
        assert!(matches!(
            crafted_collision,
            EntityError::Store(res) if matches!(*res, Resolution::Retention(DeduplicationStop::ConflictingPayload))
        ));
        app.shutdown().await.expect("shutdown app");
    })
    .await;
}

#[tokio::test]
async fn out01_rejection_noop_and_empty_drafts_parity() {
    within(async {
        let app = App::new()
            .store(Store::new(InMemoryStore::new()))
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<OriginAccount, _>("acct-out01-b".to_owned());
        let outbox = app.outbox_for::<OriginAccount, _>();
        let recipient = OwnedStreamScope::new("local", "", b"dest-2".as_slice());

        let rej_draft = vec![durable_draft(recipient, b"never-written")];
        let rejected = entity
            .handle_with_outbox(Debit(999), &rej_draft)
            .await
            .expect("rejection is Ok(Decision::Rejected)");
        assert_eq!(
            rejected,
            Decision::Rejected(InsufficientBalance {
                balance: 0,
                requested: 999,
            })
        );
        let noop_err = entity
            .handle_with_outbox(NoOpCommand, &rej_draft)
            .await
            .expect_err("noop with drafts refused");
        assert!(matches!(
            noop_err,
            EntityError::Store(res) if matches!(*res, Resolution::Prepare(PrepareError::OutboxRequiresEvents))
        ));

        let empty_id = entity.issue_command_id().await.expect("issue empty id");
        let empty_res = entity
            .handle_with_id_and_outbox(empty_id, b"plain-payload", Credit(5), &[])
            .await
            .expect("empty drafts commit");
        assert!(matches!(empty_res, Handled::Decided(Decision::Changed(_))));
        assert!(
            entity
                .recover(empty_id, b"plain-payload")
                .await
                .expect("recover empty-drafts via plain recover")
                .is_some()
        );
        assert_eq!(
            outbox
                .load_actionable(
                    &entity.outbox_scope(),
                    OutboxTime::from_unix_millis(0),
                    None,
                    batch_limit(10),
                )
                .await
                .expect("load zero intents")
                .records(),
            []
        );
        app.shutdown().await.expect("shutdown app");
    })
    .await;
}

#[tokio::test]
async fn out01_uncertain_recovery_and_stale_authority_leave_no_orphan_intents() {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<OriginAccount, _>("acct-out01-c".to_owned());
        let outbox = app.outbox_for::<OriginAccount, _>();
        let origin_scope = entity.outbox_scope();
        let stream = outbox
            .addressing()
            .stream_key(&origin_scope)
            .expect("stream");
        let recipient = OwnedStreamScope::new("local", "", b"dest-3".as_slice());
        let drafts = vec![durable_draft(recipient.clone(), b"uncertain-committed")];

        let uncertain_id = entity.issue_command_id().await.expect("issue uncertain id");
        store.raw().set_mode(WrapperFault::LoseGuardedCommitReply);
        let uncertain_err = entity
            .handle_with_id_and_outbox(uncertain_id, b"req-u", Credit(7), &drafts)
            .await
            .expect_err("lost reply returns Uncertain");
        assert!(matches!(
            uncertain_err,
            EntityError::Uncertain {
                command,
                cause: Uncertainty::Store(_),
            } if command == uncertain_id
        ));
        let recovered = entity
            .recover_with_outbox(uncertain_id, b"req-u", &drafts)
            .await
            .expect("recover_with_outbox after lost reply");
        assert!(matches!(
            recovered,
            Some(recorded) if recorded.accepted == Accepted::Changed(())
        ));

        let lost_before_id = entity.issue_command_id().await.expect("issue id");
        store
            .raw()
            .set_mode(WrapperFault::FailGuardedCommitBeforeWrite);
        let err_before = entity
            .handle_with_id_and_outbox(lost_before_id, b"req-fail", Credit(3), &drafts)
            .await
            .expect_err("pre-write I/O returns Uncertain");
        assert!(matches!(err_before, EntityError::Uncertain { .. }));
        assert_eq!(
            entity
                .recover_with_outbox(lost_before_id, b"req-fail", &drafts)
                .await
                .expect("recover missing"),
            None
        );

        let active_epoch = entity
            .hosting_epoch()
            .await
            .expect("active epoch")
            .expect("writer acquired epoch");
        let transferred = store
            .raw()
            .transfer_authority(&stream, Some(active_epoch.get()))
            .await
            .expect("transfer authority");
        assert_eq!(
            transferred,
            AuthorityChange::Advanced(
                NonZeroU64::new(active_epoch.get().get() + 1).expect("next epoch")
            )
        );
        let stale_err = entity
            .handle_with_outbox(
                Credit(1),
                &[durable_draft(recipient, b"stale-writer-intent")],
            )
            .await
            .expect_err("stale writer fenced");
        assert!(matches!(
            stale_err,
            EntityError::Store(res) if matches!(res.as_ref(), Resolution::Authority(AuthorityError::Stale { .. }))
        ));
        let final_records = outbox
            .load_actionable(
                &origin_scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect("load final records");
        assert_eq!(final_records.records().len(), 1);
        app.shutdown().await.expect("shutdown app");
    })
    .await;
}

#[tokio::test]
async fn out01_skips_non_outbox_metadata_and_rejects_corrupt_outbox_metadata() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let origin = OwnedStreamScope::new("local", "", b"meta-stream".as_slice());
        let stream = StreamKey::from_slice(b"meta-stream");

        let e1 = pending_envelope(Version::INITIAL)
            .event_type("user.raw")
            .payload(Bytes::from_static(b"{}"))
            .metadata(Bytes::from_static(b"plain-user-metadata"))
            .build()
            .expect("e1");
        let other_frame = wire::encode_frame(
            SchemaVersion::INITIAL,
            &EventType::from_static_str("custom.other.frame"),
            &Payload::from_bytes(Bytes::from_static(b"abc")).expect("payload"),
            Some(&Metadata::from_bytes(Bytes::from_static(b"hdr")).expect("meta")),
        )
        .expect("other frame");
        let e2 = pending_envelope(Version::new(2).expect("v2"))
            .event_type("user.wire")
            .payload(Bytes::from_static(b"{}"))
            .metadata(other_frame.value)
            .build()
            .expect("e2");
        store
            .raw()
            .append(&stream, None, PendingBatch::from_parts(&e1, &[e2]))
            .await
            .expect("append non-outbox metadata events");

        let outbox = MnesisOutbox::new(store.clone(), OutboxStreamAddressing::Dedicated);
        let clean = outbox
            .load_actionable(
                &origin,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(8),
            )
            .await
            .expect("non-outbox metadata skipped cleanly");
        assert_eq!(clean.records(), []);

        let corrupt_frame = wire::encode_frame(
            SchemaVersion::INITIAL,
            &EventType::from_static_str("bombay.durable.outbox-intents"),
            &Payload::from_bytes(Bytes::from_static(b"")).expect("payload"),
            Some(&Metadata::from_bytes(Bytes::from_static(b"{not-valid-json")).expect("meta")),
        )
        .expect("corrupt frame");
        let e3 = pending_envelope(Version::new(3).expect("v3"))
            .event_type("user.corrupt")
            .payload(Bytes::from_static(b"{}"))
            .metadata(corrupt_frame.value)
            .build()
            .expect("e3");
        store
            .raw()
            .append(&stream, Version::new(2), PendingBatch::of(&e3))
            .await
            .expect("append corrupt event");

        let err = outbox
            .load_actionable(
                &origin,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(8),
            )
            .await
            .expect_err("corrupt outbox-intents frame must error");
        assert!(matches!(err, MnesisOutboxError::Malformed(_)));
    })
    .await;
}

// =============================================================================
// 3. OUT-04 / OUT-06 / OUT-07 FjallStore Crash/Reopen, O(log R) Recovery,
//    Epoch Fencing, Contention, Bounded Cache, & Terminal Payload Reload
// =============================================================================

async fn commit_claim_and_reload<B: PolicyInbox + 'static>(
    outbox: &MnesisOutbox<B>,
    origin_scope: &OwnedStreamScope,
    record: &OutboxRecord,
    ep: HostingEpoch,
    now_ms: u64,
) -> OutboxRecord {
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let OutboxDecision::Claim(claim) = OutboxRelayMachine::new(&record.intent().as_intent(), ep)
        .decide(
            auth,
            &record.head().as_head(),
            OutboxEvent::Claim {
                now: OutboxTime::from_unix_millis(now_ms),
            },
        )
        .expect("claim decision")
    else {
        panic!("expected Claim decision");
    };
    assert_eq!(
        outbox
            .commit_claim(&OutboxClaimWrite::from_claim(claim, record.attempts()))
            .await
            .expect("commit claim"),
        OutboxCommit::Applied
    );
    outbox
        .load_record(record.intent().token())
        .await
        .expect("reload after claim")
        .into_record()
        .expect("record present")
}

async fn commit_event_and_reload<B: PolicyInbox + 'static>(
    outbox: &MnesisOutbox<B>,
    origin_scope: &OwnedStreamScope,
    record: &OutboxRecord,
    ep: HostingEpoch,
    event: OutboxEvent<'_>,
) -> OutboxRecord {
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let OutboxDecision::Write(update) = OutboxRelayMachine::new(&record.intent().as_intent(), ep)
        .decide(auth, &record.head().as_head(), event)
        .expect("progress decision")
    else {
        panic!("expected Write decision");
    };
    assert_eq!(
        outbox
            .commit_progress(&OutboxProgressWrite::from_update(update, record.attempts()))
            .await
            .expect("commit progress"),
        OutboxCommit::Applied
    );
    outbox
        .load_record(record.intent().token())
        .await
        .expect("reload after progress")
        .into_record()
        .expect("record present")
}

async fn seed_fjall_deep_chain(
    path: &Path,
    expected_payload: &[u8],
) -> (OwnedStreamScope, OwnedDeliveryToken) {
    let store = FjallStore::builder(path)
        .open()
        .expect("open fjall phase 1")
        .into_store();
    let app = App::new()
        .store(store)
        .actor(OriginAccount)
        .start()
        .await
        .expect("start fjall app");
    let entity = app.entity::<OriginAccount, _>("fjall-origin-1".to_owned());
    let origin_scope = entity.outbox_scope();
    let outbox = app.outbox_for::<OriginAccount, _>();
    let recipient = OwnedStreamScope::new("local", "", b"fjall-dest-1".as_slice());
    entity
        .handle_with_outbox(Credit(100), &[durable_draft(recipient, expected_payload)])
        .await
        .expect("commit fjall outbox intent");
    assert_eq!(entity.hosting_epoch().await.expect("epoch"), Some(epoch(1)));

    let mut record = outbox
        .load_actionable(
            &origin_scope,
            OutboxTime::from_unix_millis(100),
            None,
            batch_limit(8),
        )
        .await
        .expect("load ready")
        .into_records()
        .pop()
        .expect("one record");
    let tracked_token = record.intent().token().clone();

    let mut now_ms = 1_000u64;
    for cycle in 0..10u64 {
        record = commit_claim_and_reload(&outbox, &origin_scope, &record, epoch(1), now_ms).await;
        if cycle < 9 {
            let retry_event = OutboxEvent::Publication {
                attempt: record.head().stamp().as_stamp(),
                observation: PublicationObservation::Unknown(UncertainPublication::RetryAt(
                    OutboxTime::from_unix_millis(now_ms + 10),
                )),
            };
            record =
                commit_event_and_reload(&outbox, &origin_scope, &record, epoch(1), retry_event)
                    .await;
            now_ms += 20;
        }
    }
    assert_eq!(record.head().stamp().revision(), 19);
    assert_eq!(record.attempts(), 10);
    app.shutdown().await.expect("shutdown fjall app");
    (origin_scope, tracked_token)
}

async fn finish_recovered_intent_at_epoch2(
    outbox: &MnesisOutbox<FjallStore>,
    origin_scope: &OwnedStreamScope,
    recovered: &OutboxRecord,
    expected_payload: &[u8],
) {
    let recover_event = OutboxEvent::Recover {
        attempt: recovered.head().stamp().as_stamp(),
        disposition: UncertainPublication::RetryAt(OutboxTime::from_unix_millis(5_000)),
    };
    let after_rec =
        commit_event_and_reload(outbox, origin_scope, recovered, epoch(2), recover_event).await;
    assert_eq!(after_rec.attempts(), 10);

    let claimed2 = commit_claim_and_reload(outbox, origin_scope, &after_rec, epoch(2), 5_000).await;
    assert_eq!(claimed2.attempts(), 11);

    let pub_event = OutboxEvent::Publication {
        attempt: claimed2.head().stamp().as_stamp(),
        observation: PublicationObservation::Confirmed(PublicationConfirmation::RecipientCommitted),
    };
    let terminal =
        commit_event_and_reload(outbox, origin_scope, &claimed2, epoch(2), pub_event).await;
    assert_eq!(
        terminal.head().progress(),
        OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
    );
    assert_eq!(terminal.intent().payload(), expected_payload);
    assert_eq!(terminal.attempts(), 11);
    let actionable = outbox
        .load_actionable(
            origin_scope,
            OutboxTime::from_unix_millis(9_999),
            None,
            batch_limit(8),
        )
        .await
        .expect("load actionable after publish");
    assert_eq!(actionable.records(), []);
}

#[tokio::test]
async fn fjall_crash_reopen_recovers_deep_revision_chain_fences_stale_epoch_and_reloads_terminal_payload()
 {
    within(async {
        let dir = tempdir().expect("tempdir for fjall");
        let expected_payload = b"fjall-durable-outbox-payload-bytes";
        let (origin_scope, tracked_token) =
            seed_fjall_deep_chain(dir.path(), expected_payload).await;

        let store = FjallStore::builder(dir.path())
            .open()
            .expect("reopen fjall phase 2")
            .into_store();
        let outbox = MnesisOutbox::new(store.clone(), OutboxStreamAddressing::Dedicated);
        let snap = outbox
            .load_record(&tracked_token)
            .await
            .expect("cold O(log R) load after fjall reopen");
        assert_eq!(snap.authority_epoch(), Some(epoch(1)));
        let recovered = snap.into_record().expect("record recovered from disk");
        assert_eq!(recovered.head().stamp().revision(), 19);
        assert_eq!(recovered.attempts(), 10);
        assert_eq!(
            recovered.head().progress(),
            OutboxProgress::Publishing(PriorPublication::Unresolved)
        );
        assert_eq!(recovered.intent().payload(), expected_payload);

        let stream = StreamKey::from_slice(b"fjall-origin-1");
        assert_eq!(
            store
                .raw()
                .transfer_authority(&stream, Some(epoch(1).get()))
                .await
                .expect("transfer to epoch 2"),
            AuthorityChange::Advanced(epoch(2).get())
        );

        let stale_auth = OutboxAuthority::new(origin_scope.as_scope(), Some(epoch(1)));
        let OutboxDecision::Write(stale_update) =
            OutboxRelayMachine::new(&recovered.intent().as_intent(), epoch(1))
                .decide(
                    stale_auth,
                    &recovered.head().as_head(),
                    OutboxEvent::Publication {
                        attempt: recovered.head().stamp().as_stamp(),
                        observation: PublicationObservation::Confirmed(
                            PublicationConfirmation::RecipientCommitted,
                        ),
                    },
                )
                .expect("stale machine decision")
        else {
            panic!("expected stale write");
        };
        let stale_commit = outbox
            .commit_progress(&OutboxProgressWrite::from_update(
                stale_update,
                recovered.attempts(),
            ))
            .await
            .expect("fenced commit is Ok(Refused)");
        assert!(matches!(
            stale_commit,
            OutboxCommit::Refused(OutboxRefusal::EpochFenced(_))
        ));

        finish_recovered_intent_at_epoch2(&outbox, &origin_scope, &recovered, expected_payload)
            .await;
    })
    .await;
}

#[tokio::test]
async fn outbox_commit_retries_concurrent_stream_conflict_and_reports_contended_when_exhausted() {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let entity = app.entity::<OriginAccount, _>("contend-1".to_owned());
        let origin = entity.outbox_scope();
        let outbox = app.outbox_for::<OriginAccount, _>();
        let recipient = OwnedStreamScope::new("local", "", b"dest".as_slice());
        entity
            .handle_with_outbox(Credit(10), &[durable_draft(recipient, b"p")])
            .await
            .expect("commit intent");

        let rec = outbox
            .load_actionable(&origin, OutboxTime::from_unix_millis(1), None, one_limit())
            .await
            .expect("load")
            .into_records()
            .pop()
            .expect("one record");
        let auth = OutboxAuthority::new(origin.as_scope(), Some(epoch(1)));
        let OutboxDecision::Claim(claim) =
            OutboxRelayMachine::new(&rec.intent().as_intent(), epoch(1))
                .decide(
                    auth,
                    &rec.head().as_head(),
                    OutboxEvent::Claim {
                        now: OutboxTime::from_unix_millis(1),
                    },
                )
                .expect("claim")
        else {
            panic!("expected Claim");
        };
        let claim_write = OutboxClaimWrite::from_claim(claim, 0);

        store.raw().set_mode(WrapperFault::AlwaysConflict);
        assert_eq!(
            outbox
                .commit_claim(&claim_write)
                .await
                .expect("Contended is Ok(OutboxCommit::Contended)"),
            OutboxCommit::Contended
        );

        store.raw().set_mode(WrapperFault::ConflictOnceThenApply);
        assert_eq!(
            outbox
                .commit_claim(&claim_write)
                .await
                .expect("retry after single conflict"),
            OutboxCommit::Applied
        );
        assert_eq!(
            outbox
                .commit_claim(&claim_write)
                .await
                .expect("superseded commit is Ok(Refused)"),
            OutboxCommit::Refused(OutboxRefusal::SupersededWrite)
        );

        let ghost_token = OwnedDeliveryToken::new(
            origin.clone(),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(9_999_999).expect("ghost disc"),
            ),
            0,
        );
        let ghost_intent = OwnedOutboxIntent::new(
            ghost_token.clone(),
            rec.intent().route().clone(),
            b"ghost".as_slice(),
        );
        let ghost_head = OwnedOutboxHead::ready(ghost_token, epoch(1));
        let OutboxDecision::Claim(ghost_claim) =
            OutboxRelayMachine::new(&ghost_intent.as_intent(), epoch(1))
                .decide(
                    auth,
                    &ghost_head.as_head(),
                    OutboxEvent::Claim {
                        now: OutboxTime::from_unix_millis(1),
                    },
                )
                .expect("ghost claim decision")
        else {
            panic!("expected ghost Claim");
        };
        assert_eq!(
            outbox
                .commit_claim(&OutboxClaimWrite::from_claim(ghost_claim, 0))
                .await
                .expect("ghost intent refused"),
            OutboxCommit::Refused(OutboxRefusal::WrongIntent)
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn bounded_origin_cache_eviction_and_cursor_pagination_preserve_every_actionable_row() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let recipient = OwnedStreamScope::new("local", "", b"dest".as_slice());

        let a = app.entity::<OriginAccount, _>("origin-a".to_owned());
        let b = app.entity::<OriginAccount, _>("origin-b".to_owned());
        let c = app.entity::<OriginAccount, _>("origin-c".to_owned());
        let drafts_a = vec![
            durable_draft(recipient.clone(), b"a-0"),
            durable_draft(recipient.clone(), b"a-1"),
            durable_draft(recipient.clone(), b"a-2"),
        ];
        a.handle_with_outbox(Credit(1), &drafts_a).await.expect("a");
        b.handle_with_outbox(Credit(1), &[durable_draft(recipient.clone(), b"b-0")])
            .await
            .expect("b");
        c.handle_with_outbox(Credit(1), &[durable_draft(recipient, b"c-0")])
            .await
            .expect("c");

        let outbox = MnesisOutbox::with_cache_capacity(store, OutboxStreamAddressing::Dedicated, 2);
        let p1 = outbox
            .load_actionable(
                &a.outbox_scope(),
                OutboxTime::from_unix_millis(1),
                None,
                batch_limit(2),
            )
            .await
            .expect("page 1");
        assert_eq!(p1.records().len(), 2);
        let cursor = p1.next_cursor().cloned().expect("page 1 has next cursor");
        let p2 = outbox
            .load_actionable(
                &a.outbox_scope(),
                OutboxTime::from_unix_millis(1),
                Some(&cursor),
                batch_limit(2),
            )
            .await
            .expect("page 2");
        assert_eq!(p2.records().len(), 1);
        assert!(p2.next_cursor().is_none());

        assert_eq!(
            outbox
                .load_actionable(
                    &b.outbox_scope(),
                    OutboxTime::from_unix_millis(1),
                    None,
                    batch_limit(4),
                )
                .await
                .expect("b")
                .records()
                .len(),
            1
        );
        assert_eq!(
            outbox
                .load_actionable(
                    &c.outbox_scope(),
                    OutboxTime::from_unix_millis(1),
                    None,
                    batch_limit(4),
                )
                .await
                .expect("c")
                .records()
                .len(),
            1
        );
        assert_eq!(
            outbox
                .load_actionable(
                    &a.outbox_scope(),
                    OutboxTime::from_unix_millis(1),
                    None,
                    batch_limit(4),
                )
                .await
                .expect("a after eviction")
                .records()
                .len(),
            3
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

// =============================================================================
// 4. OUT-05 Recipient Transactional Deduplication (InMemory + Fjall + Relay E2E)
// =============================================================================

#[tokio::test]
async fn out05_recipient_pristine_open_duplicate_and_conflicting_payload() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(RecipientAccount)
            .start()
            .await
            .expect("start recipient app");
        let recipient = app.entity::<RecipientAccount, _>("rcpt-1".to_owned());
        let stream = StreamKey::from_slice(b"rcpt-1");
        let token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"ord-1".as_slice()),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(777).expect("d777"),
            ),
            0,
        );
        let delivery = OutboxDelivery {
            token: &token,
            payload: b"credit:50",
        };

        assert_eq!(
            recipient
                .recover_outbox_delivery(delivery)
                .await
                .expect("recover pristine"),
            None
        );
        let pristine_read = store
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("read pristine policy");
        assert!(pristine_read.policy.is_none());
        assert!(pristine_read.epoch.is_none());
        assert!(pristine_read.head.is_none());

        assert_eq!(
            recipient
                .deliver_outbox(delivery, Credit(50))
                .await
                .expect("first delivery"),
            Handled::Decided(Decision::Changed(AccountState {
                balance: 50,
                applied: 1,
            }))
        );
        assert_eq!(
            recipient
                .handle(Credit(5))
                .await
                .expect("ordinary handle after lazy open"),
            Decision::Changed(AccountState {
                balance: 55,
                applied: 2,
            })
        );

        recipient.retire().await.expect("retire recipient");
        let dup = recipient
            .deliver_outbox(delivery, Credit(50))
            .await
            .expect("duplicate delivery");
        assert!(matches!(
            dup,
            Handled::Recorded(recorded) if recorded.accepted == Accepted::Changed(())
        ));
        assert_eq!(
            recipient.state().await.expect("state unchanged"),
            AccountState {
                balance: 55,
                applied: 2,
            }
        );

        let tampered = OutboxDelivery {
            token: &token,
            payload: b"credit:999",
        };
        let conflict = recipient
            .deliver_outbox(tampered, Credit(999))
            .await
            .expect_err("tampered payload refused");
        assert!(matches!(
            conflict,
            EntityError::Store(res) if matches!(*res, Resolution::Retention(DeduplicationStop::ConflictingPayload))
        ));
        app.shutdown().await.expect("shutdown recipient app");
    })
    .await;
}

#[tokio::test]
async fn out05_recipient_horizon_bypass_stale_policy_retry_and_uncertain_delivery() {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(RecipientAccount)
            .start()
            .await
            .expect("start recipient app");
        let recipient = app.entity::<RecipientAccount, _>("rcpt-2".to_owned());

        let gen1 = CommandGeneration::new(NonZeroU64::new(1).expect("g1"));
        let gen2 = CommandGeneration::new(NonZeroU64::new(2).expect("g2"));
        recipient.handle(Credit(55)).await.expect("seed recipient");
        recipient
            .advance_window(gen2, Some(gen1))
            .await
            .expect("advance window");

        let old_gen_token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"ord-2".as_slice()),
            CommandId::new(gen1, NonZeroU128::new(888).expect("d888")),
            0,
        );
        let old_gen_delivery = OutboxDelivery {
            token: &old_gen_token,
            payload: b"credit:10",
        };
        store
            .raw()
            .set_mode(WrapperFault::AdvancePolicyOnceOnDeliveryCommit);
        let retried = recipient
            .deliver_outbox(old_gen_delivery, Credit(10))
            .await
            .expect("StalePolicy retried transparently for OutboxDelivery");
        assert_eq!(
            retried,
            Handled::Decided(Decision::Changed(AccountState {
                balance: 65,
                applied: 2,
            }))
        );

        let unc_token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"ord-3".as_slice()),
            CommandId::new(gen2, NonZeroU128::new(999).expect("d999")),
            0,
        );
        let unc_delivery = OutboxDelivery {
            token: &unc_token,
            payload: b"credit:7",
        };
        store.raw().set_mode(WrapperFault::LoseGuardedCommitReply);
        let unc_err = recipient
            .deliver_outbox(unc_delivery, Credit(7))
            .await
            .expect_err("lost reply returns UncertainDelivery");
        assert!(matches!(
            unc_err,
            EntityError::UncertainDelivery {
                token: returned_token,
                cause: Uncertainty::Store(_),
            } if *returned_token == unc_token
        ));
        let rec_unc = recipient
            .recover_outbox_delivery(unc_delivery)
            .await
            .expect("recover uncertain delivery");
        assert!(matches!(
            rec_unc,
            Some(recorded) if recorded.accepted == Accepted::Changed(())
        ));
        assert_eq!(
            recipient.state().await.expect("final state"),
            AccountState {
                balance: 72,
                applied: 3,
            }
        );
        app.shutdown().await.expect("shutdown recipient app");
    })
    .await;
}

#[tokio::test]
async fn out05_fjall_reopen_deduplicates_duplicate_delivery_across_restart() {
    within(async {
        let dir = tempdir().expect("fjall dir");
        let token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"ord-fjall".as_slice()),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(4242).expect("d4242"),
            ),
            0,
        );
        let delivery = OutboxDelivery {
            token: &token,
            payload: b"credit:40",
        };

        {
            let store = FjallStore::builder(dir.path())
                .open()
                .expect("fjall open 1")
                .into_store();
            let app = App::new()
                .store(store)
                .actor(RecipientAccount)
                .start()
                .await
                .expect("start 1");
            let rcpt = app.entity::<RecipientAccount, _>("fjall-rcpt".to_owned());
            let first = rcpt
                .deliver_outbox(delivery, Credit(40))
                .await
                .expect("deliver 1");
            assert_eq!(
                first,
                Handled::Decided(Decision::Changed(AccountState {
                    balance: 40,
                    applied: 1,
                }))
            );
            app.shutdown().await.expect("shutdown 1");
        }

        {
            let store = FjallStore::builder(dir.path())
                .open()
                .expect("fjall open 2")
                .into_store();
            let app = App::new()
                .store(store)
                .actor(RecipientAccount)
                .start()
                .await
                .expect("start 2");
            let rcpt = app.entity::<RecipientAccount, _>("fjall-rcpt".to_owned());
            let second = rcpt
                .deliver_outbox(delivery, Credit(40))
                .await
                .expect("deliver 2");
            assert!(matches!(
                second,
                Handled::Recorded(recorded) if recorded.accepted == Accepted::Changed(())
            ));
            assert_eq!(
                rcpt.state().await.expect("state after reopen"),
                AccountState {
                    balance: 40,
                    applied: 1,
                }
            );
            app.shutdown().await.expect("shutdown 2");
        }
    })
    .await;
}

// =============================================================================
// 5. End-to-End OutboxRelay + MnesisOutbox + Recipient deliver_outbox (Law 2)
// =============================================================================

#[derive(Debug)]
struct LocalTransportError(String);

impl fmt::Display for LocalTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LocalTransportError {}

struct DirectRecipientTransport<Backend: PolicyInbox + 'static> {
    recipient: bombay::durable::EntityRef<RecipientAccount, Backend>,
    drop_first_reply: AtomicBool,
    deliver_calls: AtomicUsize,
}

impl<Backend: PolicyInbox + 'static> OutboxTransportPort for DirectRecipientTransport<Backend> {
    type Error = LocalTransportError;

    async fn publish(&self, dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Self::Error> {
        self.deliver_calls.fetch_add(1, Ordering::Relaxed);
        let delivery = OutboxDelivery {
            token: dispatch.intent().token(),
            payload: dispatch.intent().payload(),
        };
        let amount =
            u64::from_be_bytes(
                dispatch.intent().payload().try_into().map_err(|cause| {
                    LocalTransportError(format!("invalid u64 payload: {cause}"))
                })?,
            );
        let res = if amount == 0 {
            self.recipient.deliver_outbox(delivery, Debit(10_000)).await
        } else {
            self.recipient
                .deliver_outbox(delivery, Credit(amount))
                .await
        };
        if self.drop_first_reply.swap(false, Ordering::AcqRel) {
            return Ok(PublicationOutcome::Uncertain);
        }
        match res {
            Ok(
                Handled::Decided(Decision::Changed(_) | Decision::NoOp(_)) | Handled::Recorded(_),
            ) => Ok(PublicationOutcome::Confirmed(
                PublicationConfirmation::RecipientCommitted,
            )),
            // Law 2: unrecorded Decision::Rejected maps to PublicationRefusal::Attempt.
            Ok(Handled::Decided(Decision::Rejected(_))) => {
                Ok(PublicationOutcome::Refused(PublicationRefusal::Attempt))
            }
            Err(cause) => Err(LocalTransportError(format!("{cause:?}"))),
        }
    }
}

#[tokio::test]
async fn end_to_end_origin_outbox_relay_to_recipient_dedup_with_duplicate_wire_delivery_and_rejection_law2()
 {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store)
            .actor(OriginAccount.family(protocol_name("origin")))
            .actor(RecipientAccount.family(protocol_name("recipient")))
            .start()
            .await
            .expect("start e2e app");

        let origin = app.entity::<OriginAccount, _>("o-1".to_owned());
        let recipient = app.entity::<RecipientAccount, _>("r-1".to_owned());
        let outbox = Arc::new(app.outbox_for::<OriginAccount, _>());

        let drafts = vec![
            durable_draft(recipient.outbox_scope(), &25u64.to_be_bytes()),
            durable_draft(recipient.outbox_scope(), &0u64.to_be_bytes()),
        ];
        origin
            .handle_with_outbox(Credit(100), &drafts)
            .await
            .expect("commit origin outbox");
        let ep = origin
            .hosting_epoch()
            .await
            .expect("epoch")
            .expect("active epoch");

        let transport = Arc::new(DirectRecipientTransport {
            recipient: app.entity::<RecipientAccount, _>("r-1".to_owned()),
            drop_first_reply: AtomicBool::new(true),
            deliver_calls: AtomicUsize::new(0),
        });
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(2).expect("2 attempts"),
            Duration::from_millis(10),
            Duration::from_millis(50),
            TerminalPoisonDisposition::DeadLetter,
        )
        .expect("retry policy");
        let relay = OutboxRelay::new(
            Arc::clone(&outbox),
            Arc::clone(&transport),
            OutboxRelayConfig::standard().with_retry(retry),
        );

        let c1 = relay
            .drain_origin(
                &origin.outbox_scope(),
                ep,
                OutboxTime::from_unix_millis(100),
            )
            .await
            .expect("cycle 1");
        assert_eq!(c1.retried, 2);
        assert_eq!(
            recipient.state().await.expect("applied once after c1"),
            AccountState {
                balance: 25,
                applied: 1,
            }
        );

        let c2 = relay
            .drain_origin(
                &origin.outbox_scope(),
                ep,
                OutboxTime::from_unix_millis(200),
            )
            .await
            .expect("cycle 2");
        assert_eq!(c2.published, 1);
        assert_eq!(c2.dead_lettered, 1);
        assert_eq!(
            recipient.state().await.expect("balance still 25"),
            AccountState {
                balance: 25,
                applied: 1,
            }
        );
        assert!(transport.deliver_calls.load(Ordering::Relaxed) >= 4);
        app.shutdown().await.expect("shutdown e2e app");
    })
    .await;
}

// =============================================================================
// 6. Defect Inversions (Proving Guards Catch Broken Stores)
// =============================================================================

fn decide_claim_write(
    rec: &OutboxRecord,
    origin_scope: &OwnedStreamScope,
    ep: HostingEpoch,
    now_ms: u64,
) -> OutboxClaimWrite {
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let OutboxDecision::Claim(claim) = OutboxRelayMachine::new(&rec.intent().as_intent(), ep)
        .decide(
            auth,
            &rec.head().as_head(),
            OutboxEvent::Claim {
                now: OutboxTime::from_unix_millis(now_ms),
            },
        )
        .expect("decide claim")
    else {
        panic!("expected claim decision");
    };
    OutboxClaimWrite::from_claim(claim, rec.attempts())
}

#[tokio::test]
async fn defect_inversion_store_ignoring_epoch_fails_outbox_fencing_check() {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let origin = app.entity::<OriginAccount, _>("inv-epoch".to_owned());
        let outbox = app.outbox_for::<OriginAccount, _>();
        let recipient = OwnedStreamScope::new("local", "", b"r".as_slice());
        origin
            .handle_with_outbox(Credit(10), &[durable_draft(recipient.clone(), b"x")])
            .await
            .expect("commit first");
        let origin_scope = origin.outbox_scope();
        let rec1 = outbox
            .load_actionable(
                &origin_scope,
                OutboxTime::from_unix_millis(1),
                None,
                one_limit(),
            )
            .await
            .expect("load rec1")
            .into_records()
            .pop()
            .expect("rec1");

        // Mid-flight TOCTOU: read_policy sees epoch 1, then authority transfers to epoch 2 inside
        // commit_guarded; real MnesisOutbox catches CommandCommit::StaleAuthority -> EpochFenced.
        let claim1 = decide_claim_write(&rec1, &origin_scope, epoch(1), 1);
        store
            .raw()
            .set_mode(WrapperFault::TransferAuthorityBeforeOutboxCommit);
        let fenced = outbox.commit_claim(&claim1).await.expect("fenced");
        assert!(matches!(
            fenced,
            OutboxCommit::Refused(OutboxRefusal::EpochFenced(_))
        ));

        // Defect inversion: transfer authority mid-commit AND ignore offered epoch inside store;
        // driving MnesisOutbox::commit_claim directly shows the guard fails when fencing is broken.
        let rec1_epoch2 = outbox
            .load_record(rec1.intent().token())
            .await
            .expect("reload rec1")
            .into_record()
            .expect("rec1 exists");
        assert_eq!(rec1_epoch2.head().stamp().revision(), 0);
        let claim_epoch2 = decide_claim_write(&rec1_epoch2, &origin_scope, epoch(2), 2);
        store
            .raw()
            .set_mode(WrapperFault::TransferAuthorityAndIgnoreEpochOnOutboxCommit);
        let broken_commit = outbox
            .commit_claim(&claim_epoch2)
            .await
            .expect("broken store ignores mid-commit epoch transfer");
        assert_eq!(broken_commit, OutboxCommit::Applied);
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn defect_inversion_store_dropping_delivery_dedup_causes_recipient_double_apply() {
    within(async {
        let store = Store::new(FaultingInbox::new(
            WrapperFault::DefectDropOutboxDeliveryDedup,
        ));
        let app = App::new()
            .store(store)
            .actor(RecipientAccount)
            .start()
            .await
            .expect("start app");
        let rcpt = app.entity::<RecipientAccount, _>("inv-dedup".to_owned());
        let token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"o-inv".as_slice()),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(55).expect("d55"),
            ),
            0,
        );
        let delivery = OutboxDelivery {
            token: &token,
            payload: b"10",
        };
        rcpt.deliver_outbox(delivery, Credit(10))
            .await
            .expect("first apply");
        rcpt.deliver_outbox(delivery, Credit(10))
            .await
            .expect("second apply under defective store");
        assert_eq!(
            rcpt.state().await.expect("state"),
            AccountState {
                balance: 20,
                applied: 2,
            }
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

// =============================================================================
// 6b. Concurrency, Corrupt Checkpoints, Guarded Races, OUT-07 Reconciled &
//     OUT-05 Post-Transfer / Loaded-Writer Regression Guards
// =============================================================================

#[tokio::test]
async fn concurrent_bounded_cache_eviction_preserves_every_intent_without_holes_or_toctou() {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let origin_a = app.entity::<OriginAccount, _>("evict-a".to_owned());
        let origin_b = app.entity::<OriginAccount, _>("evict-b".to_owned());
        let rcpt = OwnedStreamScope::new("local", "", b"evict-r".as_slice());

        origin_a
            .handle_with_outbox(Credit(1), &[durable_draft(rcpt.clone(), b"a-1")])
            .await
            .expect("a1");
        origin_b
            .handle_with_outbox(Credit(1), &[durable_draft(rcpt.clone(), b"b-1")])
            .await
            .expect("b1");

        let outbox = Arc::new(MnesisOutbox::with_cache_capacity(
            store.clone(),
            OutboxStreamAddressing::Dedicated,
            1,
        ));
        let scope_a = origin_a.outbox_scope();
        let scope_b = origin_b.outbox_scope();

        // Warm origin A (caches a-1 at next_scan_version = 2), then append a-2.
        let initial = outbox
            .load_actionable(
                &scope_a,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect("warm a");
        assert_eq!(initial.records().len(), 1);
        origin_a
            .handle_with_outbox(Credit(2), &[durable_draft(rcpt, b"a-2")])
            .await
            .expect("a2");

        // Pause Task 1 mid-incremental-scan of origin A while Task 2 evicts A via origin B.
        let (entered, release) = store
            .raw()
            .arm_read_stream_pause(StreamKey::from_slice(b"evict-a"));
        let outbox_a = Arc::clone(&outbox);
        let scope_a_task = scope_a.clone();
        let scan_a = tokio::spawn(async move {
            outbox_a
                .load_actionable(
                    &scope_a_task,
                    OutboxTime::from_unix_millis(0),
                    None,
                    batch_limit(10),
                )
                .await
        });
        entered.notified().await;
        let loaded_b = outbox
            .load_actionable(
                &scope_b,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect("load b evicts a");
        assert_eq!(loaded_b.records().len(), 1);
        release.notify_one();

        let loaded_a = scan_a
            .await
            .expect("join a")
            .expect("rescan after eviction");
        assert_eq!(loaded_a.records().len(), 2);
        let tok_a1 = loaded_a.records()[0].intent().token().clone();

        // Concurrent reads and claim under capacity-1 eviction must never yield None or WrongIntent.
        let (r1, r2, r3) = tokio::join!(
            outbox.load_record(&tok_a1),
            outbox.load_actionable(
                &scope_b,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10)
            ),
            outbox.load_actionable(
                &scope_a,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10)
            ),
        );
        let snap1 = r1.expect("load_record a1");
        assert!(snap1.record().is_some());
        assert_eq!(r2.expect("load b").records().len(), 1);
        assert_eq!(r3.expect("load a").records().len(), 2);

        let claim = decide_claim_write(snap1.record().expect("record"), &scope_a, epoch(1), 5);
        assert_eq!(
            outbox.commit_claim(&claim).await.expect("commit claim"),
            OutboxCommit::Applied
        );
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

#[tokio::test]
async fn duplicate_delivery_token_corruption_is_never_masked_across_repeated_reads() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let origin = app.entity::<OriginAccount, _>("dup-tok".to_owned());
        let scope = origin.outbox_scope();
        let rcpt = OwnedStreamScope::new("local", "", b"dup-r".as_slice());
        origin
            .handle_with_outbox(Credit(1), &[durable_draft(rcpt, b"dup-payload")])
            .await
            .expect("seed original event");

        // Extract the exact outbox-intents metadata from v1 and duplicate it onto v2.
        let stream = StreamKey::from_slice(b"dup-tok");
        let events: Vec<_> = store
            .raw()
            .read_stream(&stream, Version::INITIAL)
            .await
            .expect("read stream")
            .try_collect()
            .await
            .expect("collect");
        let raw_meta = events[0].metadata().expect("outbox metadata").to_vec();
        let dup_env = pending_envelope(Version::INITIAL.next().expect("v2"))
            .event_type("dup.corrupt")
            .payload(Bytes::from_static(b"{}"))
            .metadata(Bytes::from(raw_meta))
            .build()
            .expect("dup envelope");
        let _ = store
            .raw()
            .append(&stream, Some(Version::INITIAL), PendingBatch::of(&dup_env))
            .await
            .expect("append duplicate token");

        let outbox = app.outbox_for::<OriginAccount, _>();
        let err1 = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect_err("first read must detect duplicate token");
        assert!(matches!(err1, MnesisOutboxError::Malformed(_)));
        let err2 = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect_err("second read must still fail, never mask corruption");
        assert!(matches!(err2, MnesisOutboxError::Malformed(_)));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

fn test_outbox_head_key(
    stream: &StreamKey,
    token: &OwnedDeliveryToken,
    revision: u64,
) -> CommandKey {
    let scope = token.origin_scope();
    let mut token_bytes = Vec::new();
    for part in [
        scope.deployment().as_bytes(),
        scope.family().as_bytes(),
        scope.entity_id(),
    ] {
        token_bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
        token_bytes.extend_from_slice(part);
    }
    token_bytes.extend_from_slice(
        &token
            .origin_command()
            .generation()
            .get()
            .get()
            .to_be_bytes(),
    );
    token_bytes.extend_from_slice(&token.origin_command().discriminator().get().to_be_bytes());
    token_bytes.extend_from_slice(&token.ordinal().to_be_bytes());

    let mut id_hasher = Sha256::new();
    id_hasher.update(b"bombay/durable/outbox-head-id/v1\0");
    id_hasher.update(&token_bytes);
    id_hasher.update(revision.to_be_bytes());
    let mut id: [u8; 32] = id_hasher.finalize().into();
    id[0] = 0x02;

    let mut fp_hasher = Sha256::new();
    fp_hasher.update(b"bombay/durable/outbox-head-slot/v1\0");
    fp_hasher.update((stream.as_bytes().len() as u64).to_be_bytes());
    fp_hasher.update(stream.as_bytes());
    fp_hasher.update(id);
    let fingerprint: [u8; 32] = fp_hasher.finalize().into();

    CommandKey { id, fingerprint }
}

fn raw_outbox_head_outcome(header_json: &str) -> CommandOutcome {
    let payload =
        Payload::from_bytes(Bytes::from(header_json.as_bytes().to_vec())).expect("json payload");
    let frame = wire::encode_frame(
        SchemaVersion::INITIAL,
        &EventType::from_static_str("bombay.durable.outbox-head"),
        &payload,
        None,
    )
    .expect("encode frame");
    CommandOutcome {
        schema: SchemaVersion::INITIAL,
        payload: Payload::from_bytes(frame.value).expect("frame payload"),
    }
}

async fn write_corrupt_head_slot(
    store: &Store<InMemoryStore>,
    stream: &StreamKey,
    token: &OwnedDeliveryToken,
    revision: u64,
    header_json: &str,
) {
    let read = store
        .raw()
        .read_policy(stream, None)
        .await
        .expect("read policy");
    let write = GuardedWrite {
        key: test_outbox_head_key(stream, token, revision),
        epoch: read.epoch.expect("epoch"),
        expected: read.head,
        events: None,
        record: Some(raw_outbox_head_outcome(header_json)),
    };
    let committed = store
        .raw()
        .commit_guarded(stream, read.policy.map(|p| p.revision), write)
        .await
        .expect("commit corrupt head");
    assert!(matches!(
        committed,
        GuardedCommit::Checked(CommandCommit::Committed(_))
    ));
}

async fn assert_corrupt_head_case_rejected(
    store: &Store<InMemoryStore>,
    outbox: &MnesisOutbox<InMemoryStore>,
    origin: &bombay::durable::EntityRef<OriginAccount, InMemoryStore>,
    entity_name: &str,
    rcpt: OwnedStreamScope,
    bad_json: &str,
) {
    origin
        .handle_with_outbox(Credit(1), &[durable_draft(rcpt, b"p")])
        .await
        .expect("seed");
    let scope = origin.outbox_scope();
    let rec = outbox
        .load_actionable(&scope, OutboxTime::from_unix_millis(0), None, one_limit())
        .await
        .expect("load seeded")
        .into_records()
        .pop()
        .expect("rec");
    let token = rec.intent().token().clone();
    let stream = StreamKey::from_slice(entity_name.as_bytes());
    write_corrupt_head_slot(store, &stream, &token, 1, bad_json).await;

    let fresh = MnesisOutbox::new(store.clone(), OutboxStreamAddressing::Dedicated);
    assert!(matches!(
        fresh
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10)
            )
            .await,
        Err(MnesisOutboxError::Malformed(_))
    ));
    assert!(matches!(
        fresh.load_record(&token).await,
        Err(MnesisOutboxError::Malformed(_))
    ));

    let synth_head = OwnedOutboxHead::new(
        bombay::ports::outbox::OwnedOutboxStamp::new(token, epoch(1), 1),
        OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
    );
    let auth = OutboxAuthority::new(scope.as_scope(), Some(epoch(1)));
    let OutboxDecision::Write(upd) = OutboxRelayMachine::new(&rec.intent().as_intent(), epoch(1))
        .decide(
            auth,
            &synth_head.as_head(),
            OutboxEvent::Publication {
                attempt: synth_head.stamp().as_stamp(),
                observation: PublicationObservation::Confirmed(
                    PublicationConfirmation::RecipientCommitted,
                ),
            },
        )
        .expect("decide update")
    else {
        panic!("expected write");
    };
    let write = OutboxProgressWrite::from_update(upd, 1);
    assert!(matches!(
        fresh.commit_progress(&write).await,
        Err(MnesisOutboxError::Malformed(_))
    ));
}

#[tokio::test]
async fn corrupt_outbox_head_checkpoints_rejected_before_caching_and_invalid_proposals_refused() {
    within(async {
        let store = Store::new(InMemoryStore::new());
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let outbox = app.outbox_for::<OriginAccount, _>();
        let rcpt = OwnedStreamScope::new("local", "", b"corrupt-r".as_slice());

        let corrupt_cases = [
            ("corrupt-ready", r#"{"epoch":1,"revision":1,"progress":"Ready","attempts":1}"#),
            (
                "corrupt-zero-attempts",
                r#"{"epoch":1,"revision":1,"progress":{"Published":"RecipientCommitted"},"attempts":0}"#,
            ),
            (
                "corrupt-rev-exhausted",
                r#"{"epoch":1,"revision":1,"progress":{"Quarantined":{"RevisionExhausted":"NoUnresolvedAttempt"}},"attempts":1}"#,
            ),
            (
                "corrupt-route-mismatch",
                r#"{"epoch":1,"revision":1,"progress":{"Published":"TransportAccepted"},"attempts":1}"#,
            ),
        ];

        for (entity_name, bad_json) in corrupt_cases {
            let origin = app.entity::<OriginAccount, _>(entity_name.to_owned());
            assert_corrupt_head_case_rejected(&store, &outbox, &origin, entity_name, rcpt.clone(), bad_json).await;
        }

        // Valid intent with caller attempting attempts == 0 at revision >= 1 must be refused.
        let good = app.entity::<OriginAccount, _>("valid-attempts".to_owned());
        good.handle_with_outbox(Credit(1), &[durable_draft(rcpt, b"ok")])
            .await
            .expect("seed valid");
        let scope = good.outbox_scope();
        let rec = outbox
            .load_actionable(&scope, OutboxTime::from_unix_millis(0), None, one_limit())
            .await
            .expect("load valid")
            .into_records()
            .pop()
            .expect("rec");
        let claim = decide_claim_write(&rec, &scope, epoch(1), 1);
        assert_eq!(outbox.commit_claim(&claim).await.expect("claim"), OutboxCommit::Applied);
        let claimed = outbox
            .load_record(rec.intent().token())
            .await
            .expect("reload")
            .into_record()
            .expect("claimed");
        let auth = OutboxAuthority::new(scope.as_scope(), Some(epoch(1)));
        let OutboxDecision::Write(upd) =
            OutboxRelayMachine::new(&claimed.intent().as_intent(), epoch(1))
                .decide(
                    auth,
                    &claimed.head().as_head(),
                    OutboxEvent::Publication {
                        attempt: claimed.head().stamp().as_stamp(),
                        observation: PublicationObservation::Confirmed(
                            PublicationConfirmation::RecipientCommitted,
                        ),
                    },
                )
                .expect("decide confirm")
        else {
            panic!("expected write");
        };
        let zero_attempts = OutboxProgressWrite::from_update(upd, 0);
        assert!(matches!(
            outbox.commit_progress(&zero_attempts).await.expect("refused"),
            OutboxCommit::Refused(OutboxRefusal::InvalidProgress { .. })
        ));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

async fn assert_uncertain_outbox_commit_recovery(
    store: &Store<FaultingInbox>,
    outbox: &MnesisOutbox<FaultingInbox>,
    scope: &OwnedStreamScope,
    rec: &OutboxRecord,
) {
    let claim = decide_claim_write(rec, scope, epoch(1), 4);
    store
        .raw()
        .set_mode(WrapperFault::FailGuardedCommitBeforeWrite);
    assert!(matches!(
        outbox.commit_claim(&claim).await,
        Err(MnesisOutboxError::Commit(_))
    ));
    assert_eq!(
        outbox
            .load_record(rec.intent().token())
            .await
            .expect("reload after fail")
            .into_record()
            .expect("rec")
            .head()
            .stamp()
            .revision(),
        0
    );
    store.raw().set_mode(WrapperFault::LoseGuardedCommitReply);
    assert!(matches!(
        outbox.commit_claim(&claim).await,
        Err(MnesisOutboxError::Commit(_))
    ));
    assert_eq!(
        outbox
            .load_record(rec.intent().token())
            .await
            .expect("reload after lost reply")
            .into_record()
            .expect("rec")
            .head()
            .stamp()
            .revision(),
        1
    );
}

#[tokio::test]
async fn outbox_commit_handles_stale_policy_replayed_uncertain_conflict_none_and_contradictory_replies()
 {
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(OriginAccount)
            .start()
            .await
            .expect("start app");
        let origin = app.entity::<OriginAccount, _>("race-origin".to_owned());
        let rcpt = OwnedStreamScope::new("local", "", b"race-r".as_slice());
        origin
            .handle_with_outbox(
                Credit(5),
                &[
                    durable_draft(rcpt.clone(), b"i0"),
                    durable_draft(rcpt.clone(), b"i1"),
                    durable_draft(rcpt.clone(), b"i2"),
                    durable_draft(rcpt.clone(), b"i3"),
                    durable_draft(rcpt, b"i4"),
                ],
            )
            .await
            .expect("seed 5 intents");
        let outbox = app.outbox_for::<OriginAccount, _>();
        let scope = origin.outbox_scope();
        let records = outbox
            .load_actionable(
                &scope,
                OutboxTime::from_unix_millis(0),
                None,
                batch_limit(10),
            )
            .await
            .expect("load 5")
            .into_records();
        assert_eq!(records.len(), 5);

        // 1. StalePolicy retry succeeds when policy advances mid-commit.
        let w0 = decide_claim_write(&records[0], &scope, epoch(1), 1);
        store
            .raw()
            .set_mode(WrapperFault::AdvancePolicyOnceOnOutboxCommit);
        assert_eq!(
            outbox.commit_claim(&w0).await.expect("stale policy retry"),
            OutboxCommit::Applied
        );

        // 2. Conflict { actual: None } triggers policy re-read + retry and applies.
        let w1 = decide_claim_write(&records[1], &scope, epoch(1), 2);
        store
            .raw()
            .set_mode(WrapperFault::ConflictActualNoneOnceOnOutboxCommit);
        assert_eq!(
            outbox.commit_claim(&w1).await.expect("conflict none retry"),
            OutboxCommit::Applied
        );

        // 3. Concurrent slot race returning CommandCommit::Replayed -> SupersededWrite.
        let w2 = decide_claim_write(&records[2], &scope, epoch(1), 3);
        store
            .raw()
            .set_mode(WrapperFault::PreCommitSlotRaceOnOutboxCommit);
        assert_eq!(
            outbox.commit_claim(&w2).await.expect("replayed slot"),
            OutboxCommit::Refused(OutboxRefusal::SupersededWrite)
        );

        // 4. Uncertain commit: fail before write vs lose reply after write, recovered via load_record.
        assert_uncertain_outbox_commit_recovery(&store, &outbox, &scope, &records[3]).await;

        // 5. Contradictory Conflict, non-advancing StalePolicy, and HeadRegressed surface typed errors.
        let w4 = decide_claim_write(&records[4], &scope, epoch(1), 5);
        store
            .raw()
            .set_mode(WrapperFault::ContradictoryConflictOnOutboxCommit);
        assert!(matches!(
            outbox.commit_claim(&w4).await,
            Err(MnesisOutboxError::Malformed(_))
        ));
        store
            .raw()
            .set_mode(WrapperFault::NonAdvancingStalePolicyOnOutboxCommit);
        assert!(matches!(
            outbox.commit_claim(&w4).await,
            Err(MnesisOutboxError::Malformed(_))
        ));
        store
            .raw()
            .set_mode(WrapperFault::HeadRegressedOnOutboxCommit);
        assert!(matches!(
            outbox.commit_claim(&w4).await,
            Err(MnesisOutboxError::HeadRegressed { .. })
        ));
        app.shutdown().await.expect("shutdown");
    })
    .await;
}

async fn seed_fjall_reconciling_pair(
    path: &Path,
) -> (OwnedStreamScope, OwnedDeliveryToken, OwnedDeliveryToken) {
    let store = FjallStore::builder(path)
        .open()
        .expect("open fjall 1")
        .into_store();
    let app = App::new()
        .store(store)
        .actor(OriginAccount)
        .start()
        .await
        .expect("start app 1");
    let origin = app.entity::<OriginAccount, _>("stripe-acct".to_owned());
    origin
        .handle_with_outbox(
            Credit(100),
            &[
                external_draft(b"stripe/charge", ExternalEffectContract::Reconciled, b"c1"),
                external_draft(b"stripe/charge", ExternalEffectContract::Reconciled, b"c2"),
            ],
        )
        .await
        .expect("seed reconciled");
    let scope = origin.outbox_scope();
    let outbox = app.outbox_for::<OriginAccount, _>();
    let recs = outbox
        .load_actionable(
            &scope,
            OutboxTime::from_unix_millis(1),
            None,
            batch_limit(10),
        )
        .await
        .expect("load 2")
        .into_records();
    assert_eq!(recs.len(), 2);

    for rec in &recs {
        let claim = decide_claim_write(rec, &scope, epoch(1), 1);
        assert_eq!(
            outbox.commit_claim(&claim).await.expect("claim"),
            OutboxCommit::Applied
        );
        let claimed = outbox
            .load_record(rec.intent().token())
            .await
            .expect("reload")
            .into_record()
            .expect("claimed");
        let auth = OutboxAuthority::new(scope.as_scope(), Some(epoch(1)));
        let OutboxDecision::Write(upd) =
            OutboxRelayMachine::new(&claimed.intent().as_intent(), epoch(1))
                .decide(
                    auth,
                    &claimed.head().as_head(),
                    OutboxEvent::Publication {
                        attempt: claimed.head().stamp().as_stamp(),
                        observation: PublicationObservation::Unknown(
                            UncertainPublication::Reconcile,
                        ),
                    },
                )
                .expect("decide reconciling")
        else {
            panic!("expected reconciling write");
        };
        assert_eq!(
            outbox
                .commit_progress(&OutboxProgressWrite::from_update(upd, claimed.attempts()))
                .await
                .expect("commit reconciling"),
            OutboxCommit::Applied
        );
    }
    let t0 = recs[0].intent().token().clone();
    let t1 = recs[1].intent().token().clone();
    app.shutdown().await.expect("shutdown 1");
    (scope, t0, t1)
}

async fn resolve_reconciled_at_epoch2(
    outbox: &MnesisOutbox<FjallStore>,
    scope: &OwnedStreamScope,
    token: &OwnedDeliveryToken,
    observation: ReconciliationObservation,
    expected_progress: OutboxProgress,
) {
    let auth2 = OutboxAuthority::new(scope.as_scope(), Some(epoch(2)));
    let rec = outbox
        .load_record(token)
        .await
        .expect("cold load reconciling")
        .into_record()
        .expect("exists");
    assert_eq!(rec.head().progress(), OutboxProgress::Reconciling);
    let OutboxDecision::Write(take) = OutboxRelayMachine::new(&rec.intent().as_intent(), epoch(2))
        .decide(
            auth2,
            &rec.head().as_head(),
            OutboxEvent::TakeReconciliation,
        )
        .expect("take reconciliation")
    else {
        panic!("expected take reconciliation");
    };
    assert_eq!(
        outbox
            .commit_progress(&OutboxProgressWrite::from_update(take, rec.attempts()))
            .await
            .expect("commit take"),
        OutboxCommit::Applied
    );
    let claimed_rec = outbox
        .load_record(token)
        .await
        .expect("reload taken")
        .into_record()
        .expect("taken");
    let OutboxDecision::Write(resolved) =
        OutboxRelayMachine::new(&claimed_rec.intent().as_intent(), epoch(2))
            .decide(
                auth2,
                &claimed_rec.head().as_head(),
                OutboxEvent::Reconciliation {
                    attempt: claimed_rec.head().stamp().as_stamp(),
                    observation,
                },
            )
            .expect("decide reconciliation")
    else {
        panic!("expected reconciliation write");
    };
    assert_eq!(
        outbox
            .commit_progress(&OutboxProgressWrite::from_update(
                resolved,
                claimed_rec.attempts()
            ))
            .await
            .expect("commit resolved"),
        OutboxCommit::Applied
    );
    let done = outbox
        .load_record(token)
        .await
        .expect("reload resolved")
        .into_record()
        .expect("done");
    assert_eq!(done.head().progress(), expected_progress);
}

#[tokio::test]
async fn out07_reconciled_external_effect_persists_across_fjall_reopen_and_epoch_failover() {
    within(async {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().to_path_buf();
        let (scope, tok_confirm, tok_quarantine) = seed_fjall_reconciling_pair(&path).await;

        {
            let store = FjallStore::builder(&path)
                .open()
                .expect("open fjall 2")
                .into_store();
            let stream = StreamKey::from_slice(b"stripe-acct");
            assert_eq!(
                store
                    .raw()
                    .transfer_authority(&stream, Some(epoch(1).get()))
                    .await
                    .expect("transfer to epoch 2"),
                AuthorityChange::Advanced(epoch(2).get())
            );
            let outbox = MnesisOutbox::new(store, OutboxStreamAddressing::Dedicated);
            resolve_reconciled_at_epoch2(
                &outbox,
                &scope,
                &tok_confirm,
                ReconciliationObservation::ConfirmedApplied,
                OutboxProgress::Published(PublicationConfirmation::ExternalEffectConfirmed),
            )
            .await;
            resolve_reconciled_at_epoch2(
                &outbox,
                &scope,
                &tok_quarantine,
                ReconciliationObservation::Quarantine,
                OutboxProgress::Quarantined(OutboxQuarantine::Unresolved),
            )
            .await;
        }

        let store = FjallStore::builder(&path)
            .open()
            .expect("open fjall 3")
            .into_store();
        let outbox = MnesisOutbox::new(store, OutboxStreamAddressing::Dedicated);
        let confirmed = outbox
            .load_record(&tok_confirm)
            .await
            .expect("reload confirmed")
            .into_record()
            .expect("confirmed");
        assert_eq!(
            confirmed.head().progress(),
            OutboxProgress::Published(PublicationConfirmation::ExternalEffectConfirmed)
        );
        assert_eq!(confirmed.intent().payload(), b"c1");
        let quarantined = outbox
            .load_record(&tok_quarantine)
            .await
            .expect("reload quarantined")
            .into_record()
            .expect("quarantined");
        assert_eq!(
            quarantined.head().progress(),
            OutboxProgress::Quarantined(OutboxQuarantine::Unresolved)
        );
        assert_eq!(quarantined.intent().payload(), b"c2");
    })
    .await;
}

#[tokio::test]
async fn out05_recipient_deduplicates_after_authority_transfer_and_guards_loaded_writer_regression()
{
    within(async {
        let store = Store::new(FaultingInbox::new(WrapperFault::None));
        let app = App::new()
            .store(store.clone())
            .actor(RecipientAccount)
            .start()
            .await
            .expect("start app");
        let rcpt = app.entity::<RecipientAccount, _>("xfer-rcpt".to_owned());
        let token = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"o-xfer".as_slice()),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(901).expect("d901"),
            ),
            0,
        );
        let delivery = OutboxDelivery {
            token: &token,
            payload: b"25",
        };
        let first = rcpt
            .deliver_outbox(delivery, Credit(25))
            .await
            .expect("first delivery");
        assert!(matches!(first, Handled::Decided(Decision::Changed(_))));

        // Transfer recipient authority to epoch 2, then open a fresh App instance and redeliver.
        let stream = StreamKey::from_slice(b"xfer-rcpt");
        assert_eq!(
            store
                .raw()
                .transfer_authority(&stream, Some(epoch(1).get()))
                .await
                .expect("transfer recipient epoch"),
            AuthorityChange::Advanced(epoch(2).get())
        );
        let app2 = App::new()
            .store(store.clone())
            .actor(RecipientAccount)
            .start()
            .await
            .expect("start app2");
        let rcpt2 = app2.entity::<RecipientAccount, _>("xfer-rcpt".to_owned());
        let dup_after_xfer = rcpt2
            .deliver_outbox(delivery, Credit(25))
            .await
            .expect("dedup after transfer");
        assert!(matches!(dup_after_xfer, Handled::Recorded(_)));
        assert_eq!(rcpt2.state().await.expect("state").applied, 1);

        // Loaded writer on `rcpt` encountering a regressed/wiped backend returning (None, None, None)
        // must NOT call open_initial and must surface AuthorityError::EpochRegressed.
        let token2 = OwnedDeliveryToken::new(
            OwnedStreamScope::new("prod", "orders", b"o-xfer".as_slice()),
            CommandId::new(
                CommandGeneration::new(NonZeroU64::new(1).expect("g1")),
                NonZeroU128::new(902).expect("d902"),
            ),
            0,
        );
        store
            .raw()
            .set_mode(WrapperFault::RegressPolicyToEmptyOnRead);
        let regressed = rcpt
            .deliver_outbox(
                OutboxDelivery {
                    token: &token2,
                    payload: b"5",
                },
                Credit(5),
            )
            .await
            .expect_err("loaded writer must detect regressed empty store");
        assert!(matches!(
            regressed,
            EntityError::Store(res) if matches!(res.as_ref(), Resolution::Authority(AuthorityError::EpochRegressed { .. }))
        ));
        store.raw().set_mode(WrapperFault::None);
        app2.shutdown().await.expect("shutdown app2");
        app.shutdown().await.expect("shutdown app");
    })
    .await;
}

// =============================================================================
// 7. Proptest State Machine Over MnesisOutbox Transitions, Epoch Transfers,
//    Stale-Epoch Refusals, Reconciled External Effects, Cache Resets, and
//    Duplicate Recipient Deliveries (with full proptest counterexample shrinking)
// =============================================================================

#[derive(Clone, Copy, Debug)]
enum ModelOp {
    Claim,
    Confirm,
    UncertainRetry,
    RefuseAttempt,
    StaleEpochClaim,
    ReconcileStep,
    TransferEpoch,
    ResetOutboxCache,
    DeliverToRecipient { duplicate: bool },
}

fn model_op_strategy() -> impl Strategy<Value = ModelOp> {
    prop_oneof![
        3 => Just(ModelOp::Claim),
        2 => Just(ModelOp::Confirm),
        2 => Just(ModelOp::UncertainRetry),
        1 => Just(ModelOp::RefuseAttempt),
        2 => Just(ModelOp::StaleEpochClaim),
        2 => Just(ModelOp::ReconcileStep),
        2 => Just(ModelOp::TransferEpoch),
        2 => Just(ModelOp::ResetOutboxCache),
        3 => any::<bool>().prop_map(|duplicate| ModelOp::DeliverToRecipient { duplicate }),
    ]
}

struct ModelTracker {
    expected_epoch: u64,
    expected_revision: u64,
    expected_attempts: u32,
    reconciled_revision: u64,
    reconciled_attempts: u32,
    delivered_tokens: BTreeSet<OwnedDeliveryToken>,
    now_ms: u64,
}

fn publishing_event_for(
    op: ModelOp,
    rec: &OutboxRecord,
    ep: HostingEpoch,
    now_ms: u64,
) -> Option<OutboxEvent<'_>> {
    let OutboxProgress::Publishing(prior) = rec.head().progress() else {
        return None;
    };
    let same_epoch = rec.head().stamp().epoch() == ep;
    let stamp = rec.head().stamp().as_stamp();
    match op {
        ModelOp::Confirm if same_epoch => Some(OutboxEvent::Publication {
            attempt: stamp,
            observation: PublicationObservation::Confirmed(
                PublicationConfirmation::RecipientCommitted,
            ),
        }),
        ModelOp::UncertainRetry if same_epoch => Some(OutboxEvent::Publication {
            attempt: stamp,
            observation: PublicationObservation::Unknown(UncertainPublication::RetryAt(
                OutboxTime::from_unix_millis(now_ms + 10),
            )),
        }),
        ModelOp::UncertainRetry => Some(OutboxEvent::Recover {
            attempt: stamp,
            disposition: UncertainPublication::RetryAt(OutboxTime::from_unix_millis(now_ms + 10)),
        }),
        ModelOp::RefuseAttempt if same_epoch => Some(OutboxEvent::Publication {
            attempt: stamp,
            observation: PublicationObservation::Refused {
                evidence: PublicationRefusal::Attempt,
                disposition: if prior == PriorPublication::Unresolved {
                    PoisonDisposition::Quarantine
                } else {
                    PoisonDisposition::DeadLetter
                },
            },
        }),
        _ => None,
    }
}

async fn step_stale_epoch_claim(
    outbox: &MnesisOutbox<InMemoryStore>,
    origin_scope: &OwnedStreamScope,
    rec: &OutboxRecord,
    tracker: &ModelTracker,
) {
    if tracker.expected_epoch <= 1
        || !matches!(
            rec.head().progress(),
            OutboxProgress::Ready | OutboxProgress::RetryAt { .. }
        )
    {
        return;
    }
    let stale_ep = epoch(tracker.expected_epoch - 1);
    let stale_auth = OutboxAuthority::new(origin_scope.as_scope(), Some(stale_ep));
    let intent_view = rec.intent().as_intent();
    if let Ok(OutboxDecision::Claim(claim)) = OutboxRelayMachine::new(&intent_view, stale_ep)
        .decide(
            stale_auth,
            &rec.head().as_head(),
            OutboxEvent::Claim {
                now: OutboxTime::from_unix_millis(tracker.now_ms),
            },
        )
    {
        let res = outbox
            .commit_claim(&OutboxClaimWrite::from_claim(claim, rec.attempts()))
            .await
            .expect("stale claim");
        assert!(matches!(
            res,
            OutboxCommit::Refused(OutboxRefusal::EpochFenced(_))
        ));
    }
}

async fn step_claim_transition(
    outbox: &MnesisOutbox<InMemoryStore>,
    origin_scope: &OwnedStreamScope,
    rec: &OutboxRecord,
    ep: HostingEpoch,
    tracker: &mut ModelTracker,
) {
    if !matches!(
        rec.head().progress(),
        OutboxProgress::Ready | OutboxProgress::RetryAt { .. }
    ) {
        return;
    }
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let intent_view = rec.intent().as_intent();
    if let Ok(OutboxDecision::Claim(claim)) = OutboxRelayMachine::new(&intent_view, ep).decide(
        auth,
        &rec.head().as_head(),
        OutboxEvent::Claim {
            now: OutboxTime::from_unix_millis(tracker.now_ms),
        },
    ) {
        let committed = outbox
            .commit_claim(&OutboxClaimWrite::from_claim(claim, rec.attempts()))
            .await
            .expect("commit claim");
        assert_eq!(committed, OutboxCommit::Applied);
        tracker.expected_revision += 1;
        tracker.expected_attempts += 1;
    }
}

async fn step_outbox_transition(
    outbox: &MnesisOutbox<InMemoryStore>,
    origin_scope: &OwnedStreamScope,
    token: &OwnedDeliveryToken,
    op: ModelOp,
    tracker: &mut ModelTracker,
) {
    let snap = outbox.load_record(token).await.expect("load_record");
    assert_eq!(snap.authority_epoch(), Some(epoch(tracker.expected_epoch)));
    let rec = snap.into_record().expect("record exists");
    assert_eq!(rec.head().stamp().revision(), tracker.expected_revision);
    assert_eq!(rec.attempts(), tracker.expected_attempts);

    if matches!(op, ModelOp::StaleEpochClaim) {
        step_stale_epoch_claim(outbox, origin_scope, &rec, tracker).await;
        return;
    }

    let ep = epoch(tracker.expected_epoch);
    if matches!(op, ModelOp::Claim) {
        step_claim_transition(outbox, origin_scope, &rec, ep, tracker).await;
        return;
    }

    let Some(event) = publishing_event_for(op, &rec, ep, tracker.now_ms) else {
        return;
    };
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let intent_view = rec.intent().as_intent();
    if let Ok(OutboxDecision::Write(upd)) =
        OutboxRelayMachine::new(&intent_view, ep).decide(auth, &rec.head().as_head(), event)
    {
        let committed = outbox
            .commit_progress(&OutboxProgressWrite::from_update(upd, rec.attempts()))
            .await
            .expect("commit progress");
        assert_eq!(committed, OutboxCommit::Applied);
        tracker.expected_revision += 1;
    }
}

async fn step_reconciled_transition(
    outbox: &MnesisOutbox<InMemoryStore>,
    origin_scope: &OwnedStreamScope,
    token: &OwnedDeliveryToken,
    tracker: &mut ModelTracker,
) {
    let rec = outbox
        .load_record(token)
        .await
        .expect("load reconciled")
        .into_record()
        .expect("reconciled exists");
    assert_eq!(rec.head().stamp().revision(), tracker.reconciled_revision);
    assert_eq!(rec.attempts(), tracker.reconciled_attempts);

    let ep = epoch(tracker.expected_epoch);
    let auth = OutboxAuthority::new(origin_scope.as_scope(), Some(ep));
    let intent_view = rec.intent().as_intent();
    let machine = OutboxRelayMachine::new(&intent_view, ep);
    let same_epoch = rec.head().stamp().epoch() == ep;
    let stamp = rec.head().stamp().as_stamp();

    let event = match rec.head().progress() {
        OutboxProgress::Ready => OutboxEvent::Claim {
            now: OutboxTime::from_unix_millis(tracker.now_ms),
        },
        OutboxProgress::Publishing(_) if same_epoch => OutboxEvent::Publication {
            attempt: stamp,
            observation: PublicationObservation::Unknown(UncertainPublication::Reconcile),
        },
        OutboxProgress::Publishing(_) => OutboxEvent::Recover {
            attempt: stamp,
            disposition: UncertainPublication::Reconcile,
        },
        OutboxProgress::Reconciling if !same_epoch => OutboxEvent::TakeReconciliation,
        OutboxProgress::Reconciling => OutboxEvent::Reconciliation {
            attempt: stamp,
            observation: ReconciliationObservation::ConfirmedApplied,
        },
        _ => return,
    };

    match machine.decide(auth, &rec.head().as_head(), event) {
        Ok(OutboxDecision::Claim(claim)) => {
            assert_eq!(
                outbox
                    .commit_claim(&OutboxClaimWrite::from_claim(claim, rec.attempts()))
                    .await
                    .expect("claim reconciled"),
                OutboxCommit::Applied
            );
            tracker.reconciled_revision += 1;
            tracker.reconciled_attempts += 1;
        }
        Ok(OutboxDecision::Write(upd)) => {
            assert_eq!(
                outbox
                    .commit_progress(&OutboxProgressWrite::from_update(upd, rec.attempts()))
                    .await
                    .expect("progress reconciled"),
                OutboxCommit::Applied
            );
            tracker.reconciled_revision += 1;
        }
        _ => {}
    }
}

async fn step_deliver_to_recipient(
    rcpt: &bombay::durable::EntityRef<RecipientAccount, InMemoryStore>,
    token: &OwnedDeliveryToken,
    duplicate: bool,
    tracker: &mut ModelTracker,
) {
    if !duplicate && !tracker.delivered_tokens.is_empty() {
        return;
    }
    let res = rcpt
        .deliver_outbox(
            OutboxDelivery {
                token,
                payload: b"p-payload",
            },
            Credit(1),
        )
        .await
        .expect("deliver_outbox");
    if tracker.delivered_tokens.insert(token.clone()) {
        assert!(matches!(res, Handled::Decided(Decision::Changed(_))));
    } else {
        assert!(matches!(res, Handled::Recorded(_)));
    }
    let state = rcpt.state().await.expect("rcpt state");
    assert_eq!(state.applied, 1);
    assert_eq!(state.balance, 1);
}

async fn verify_final_model_state(
    store: Store<InMemoryStore>,
    addressing: OutboxStreamAddressing,
    rcpt: &bombay::durable::EntityRef<RecipientAccount, InMemoryStore>,
    token: &OwnedDeliveryToken,
    reconciled_token: &OwnedDeliveryToken,
    tracker: &ModelTracker,
) {
    let fresh = MnesisOutbox::new(store, addressing);
    let final_snap = fresh.load_record(token).await.expect("final cold load");
    assert_eq!(
        final_snap.authority_epoch(),
        Some(epoch(tracker.expected_epoch))
    );
    let final_rec = final_snap.into_record().expect("record retained");
    assert_eq!(
        final_rec.head().stamp().revision(),
        tracker.expected_revision
    );
    assert_eq!(final_rec.attempts(), tracker.expected_attempts);
    assert_eq!(final_rec.intent().payload(), b"p-payload");

    let rec_final = fresh
        .load_record(reconciled_token)
        .await
        .expect("final reconciled load")
        .into_record()
        .expect("reconciled retained");
    assert_eq!(
        rec_final.head().stamp().revision(),
        tracker.reconciled_revision
    );
    assert_eq!(rec_final.attempts(), tracker.reconciled_attempts);
    assert_eq!(rec_final.intent().payload(), b"r-payload");

    if !tracker.delivered_tokens.is_empty() {
        assert_eq!(rcpt.state().await.expect("final rcpt state").applied, 1);
    }
}

async fn run_outbox_model_sequence(ops: Vec<ModelOp>) {
    let store = Store::new(InMemoryStore::new());
    let app = App::new()
        .store(store.clone())
        .actor(OriginAccount.family(protocol_name("prop_origin")))
        .actor(RecipientAccount.family(protocol_name("prop_recipient")))
        .start()
        .await
        .expect("start proptest app");

    let origin = app.entity::<OriginAccount, _>("p-orig".to_owned());
    let rcpt = app.entity::<RecipientAccount, _>("p-rcpt".to_owned());
    let origin_scope = origin.outbox_scope();
    origin
        .handle_with_outbox(
            Credit(10),
            &[
                durable_draft(rcpt.outbox_scope(), b"p-payload"),
                external_draft(b"ext/rec", ExternalEffectContract::Reconciled, b"r-payload"),
            ],
        )
        .await
        .expect("seed intents");

    let mut outbox = app.outbox_for::<OriginAccount, _>();
    let addressing = outbox.addressing().clone();
    let stream = addressing.stream_key(&origin_scope).expect("origin stream");
    let seeded = outbox
        .load_actionable(
            &origin_scope,
            OutboxTime::from_unix_millis(0),
            None,
            batch_limit(10),
        )
        .await
        .expect("initial load")
        .into_records();
    let token = seeded[0].intent().token().clone();
    let reconciled_token = seeded[1].intent().token().clone();

    let mut tracker = ModelTracker {
        expected_epoch: 1,
        expected_revision: 0,
        expected_attempts: 0,
        reconciled_revision: 0,
        reconciled_attempts: 0,
        delivered_tokens: BTreeSet::new(),
        now_ms: 1_000,
    };

    for op in ops {
        tracker.now_ms += 100;
        match op {
            ModelOp::TransferEpoch => {
                let next = store
                    .raw()
                    .transfer_authority(&stream, Some(epoch(tracker.expected_epoch).get()))
                    .await
                    .expect("transfer epoch");
                assert_eq!(
                    next,
                    AuthorityChange::Advanced(epoch(tracker.expected_epoch + 1).get())
                );
                tracker.expected_epoch += 1;
            }
            ModelOp::ResetOutboxCache => {
                outbox = MnesisOutbox::new(store.clone(), addressing.clone());
            }
            ModelOp::DeliverToRecipient { duplicate } => {
                step_deliver_to_recipient(&rcpt, &token, duplicate, &mut tracker).await;
            }
            ModelOp::ReconcileStep => {
                step_reconciled_transition(&outbox, &origin_scope, &reconciled_token, &mut tracker)
                    .await;
            }
            ModelOp::Claim
            | ModelOp::Confirm
            | ModelOp::UncertainRetry
            | ModelOp::RefuseAttempt
            | ModelOp::StaleEpochClaim => {
                step_outbox_transition(&outbox, &origin_scope, &token, op, &mut tracker).await;
            }
        }
    }

    verify_final_model_state(
        store,
        addressing,
        &rcpt,
        &token,
        &reconciled_token,
        &tracker,
    )
    .await;
    app.shutdown().await.expect("shutdown proptest app");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proptest_mnesis_outbox_linearizable_revisions_attempts_and_recipient_once_only() {
    let handle = tokio::runtime::Handle::current();
    let strategy = prop::collection::vec(model_op_strategy(), 1..25);
    tokio::task::block_in_place(move || {
        let mut runner = TestRunner::new(ProptestRunnerConfig {
            cases: 32,
            ..ProptestRunnerConfig::default()
        });
        runner
            .run(&strategy, |ops| {
                handle.block_on(within(run_outbox_model_sequence(ops)));
                Ok(())
            })
            .expect("proptest linearizable outbox model");
    });
}
