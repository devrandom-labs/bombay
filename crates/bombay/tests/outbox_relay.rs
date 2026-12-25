//! Deterministic Layer 2b outbox port, bounded relay, `ClusterSimulator`, and defect-inversion tests
//! (`OUT-02`, `OUT-04`, `OUT-06`, `OUT-07`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::{Future, ready};
use std::io;
use std::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bombay::ports::outbox::{
    ActionableOutbox, CommandGeneration, CommandId, ExternalEffectContract, FixedOutboxClock,
    HostingEpoch, OutboxAuthority, OutboxClaimWrite, OutboxClock, OutboxCommit, OutboxConfigError,
    OutboxCycleReport, OutboxDecision, OutboxDispatch, OutboxDraft, OutboxEvent, OutboxItemFailure,
    OutboxPort, OutboxProgress, OutboxProgressWrite, OutboxQuarantine, OutboxRecord, OutboxRefusal,
    OutboxRelay, OutboxRelayConfig, OutboxRelayError, OutboxRelayHandle, OutboxRelayMachine,
    OutboxRetryPolicy, OutboxShutdownReason, OutboxShutdownReport, OutboxSnapshot, OutboxTime,
    OutboxTransportPort, OwnedDeliveryToken, OwnedOutboxHead, OwnedOutboxIntent, OwnedOutboxRoute,
    OwnedOutboxStamp, OwnedStreamScope, PriorPublication, PublicationAck, PublicationConfirmation,
    PublicationObservation, PublicationOutcome, PublicationRefusal, ReconciliationOutcome,
    SystemOutboxClock, TerminalPoisonDisposition, UncertainPublication,
};
use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use bombay::testing::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, LinkState, PacketAction, PacketId,
    ScenarioEvent, ScenarioInput, SimHost,
};
use parking_lot::Mutex;
use tokio::sync::watch;

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero test epoch"))
}

fn command_id(generation: u64, discriminator: u128) -> CommandId {
    CommandId::new(
        CommandGeneration::new(NonZeroU64::new(generation).expect("non-zero generation")),
        NonZeroU128::new(discriminator).expect("non-zero discriminator"),
    )
}

fn origin_scope(entity: &[u8]) -> OwnedStreamScope {
    OwnedStreamScope::new("prod", "orders", entity)
}

fn recipient_scope(entity: &[u8]) -> OwnedStreamScope {
    OwnedStreamScope::new("prod", "ledger", entity)
}

fn token_for(origin: &OwnedStreamScope, ordinal: u32) -> OwnedDeliveryToken {
    OwnedDeliveryToken::new(origin.clone(), command_id(1, 42), ordinal)
}

fn durable_intent(
    origin: &OwnedStreamScope,
    ordinal: u32,
    acknowledgement: PublicationAck,
) -> OwnedOutboxIntent {
    OwnedOutboxIntent::new(
        token_for(origin, ordinal),
        OwnedOutboxRoute::Durable {
            recipient: recipient_scope(b"acct-1"),
            acknowledgement,
        },
        format!("payload-{ordinal}").into_bytes(),
    )
}

fn external_intent(
    origin: &OwnedStreamScope,
    ordinal: u32,
    contract: ExternalEffectContract,
) -> OwnedOutboxIntent {
    OwnedOutboxIntent::new(
        token_for(origin, ordinal),
        OwnedOutboxRoute::External {
            destination: Arc::from(&b"webhook://payments"[..]),
            contract,
        },
        format!("ext-{ordinal}").into_bytes(),
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimStoreError(&'static str);

impl fmt::Display for SimStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SimStoreError {}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SimTransportError(&'static str);

impl fmt::Display for SimTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for SimTransportError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StoreFault {
    None,
    FailNextRead,
    FailNextLoadRecord,
    FailNextClaim,
    ContendNextClaim,
    FailNextProgress,
    ContendNextProgress,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EpochFenceMode {
    Enforced,
    BrokenIgnored,
}

struct SimOutboxStoreInner {
    epochs: BTreeMap<OwnedStreamScope, Option<HostingEpoch>>,
    records: BTreeMap<OwnedDeliveryToken, OutboxRecord>,
    fault: StoreFault,
    fence_mode: EpochFenceMode,
    advance_epoch_before_next_claim: Option<(OwnedStreamScope, Option<HostingEpoch>)>,
    inject_foreign_record_once: Option<OutboxRecord>,
    load_actionable_gate: Option<Arc<PublishGate>>,
}

struct SimOutboxStore {
    inner: Mutex<SimOutboxStoreInner>,
    reads: watch::Sender<usize>,
}

impl SimOutboxStore {
    fn new() -> Self {
        Self::with_fence_mode(EpochFenceMode::Enforced)
    }

    fn with_fence_mode(fence_mode: EpochFenceMode) -> Self {
        let (reads, _) = watch::channel(0);
        Self {
            inner: Mutex::new(SimOutboxStoreInner {
                epochs: BTreeMap::new(),
                records: BTreeMap::new(),
                fault: StoreFault::None,
                fence_mode,
                advance_epoch_before_next_claim: None,
                inject_foreign_record_once: None,
                load_actionable_gate: None,
            }),
            reads,
        }
    }

    fn read_count(&self) -> usize {
        *self.reads.borrow()
    }

    async fn wait_reads(&self, target: usize) {
        let mut rx = self.reads.subscribe();
        let _observed = rx
            .wait_for(|count| *count >= target)
            .await
            .expect("reads watch stays open");
    }

    fn set_epoch(&self, origin: OwnedStreamScope, authority: Option<HostingEpoch>) {
        let mut inner = self.inner.lock();
        inner.epochs.insert(origin, authority);
    }

    fn advance_epoch_before_next_claim(
        &self,
        origin: OwnedStreamScope,
        authority: Option<HostingEpoch>,
    ) {
        let mut inner = self.inner.lock();
        inner.advance_epoch_before_next_claim = Some((origin, authority));
    }

    fn inject_foreign_record_once(&self, record: OutboxRecord) {
        let mut inner = self.inner.lock();
        inner.inject_foreign_record_once = Some(record);
    }

    fn set_load_actionable_gate(&self, gate: Option<Arc<PublishGate>>) {
        let mut inner = self.inner.lock();
        inner.load_actionable_gate = gate;
    }

    fn insert_ready(&self, intent: OwnedOutboxIntent, initial_epoch: HostingEpoch) {
        let head = OwnedOutboxHead::ready(intent.token().clone(), initial_epoch);
        let record = OutboxRecord::new(intent, head, 0).expect("valid ready record");
        let mut inner = self.inner.lock();
        inner
            .records
            .insert(record.intent().token().clone(), record);
    }

    fn insert_record(&self, record: OutboxRecord) {
        let mut inner = self.inner.lock();
        inner
            .records
            .insert(record.intent().token().clone(), record);
    }

    fn set_fault(&self, fault: StoreFault) {
        let mut inner = self.inner.lock();
        inner.fault = fault;
    }

    fn record(&self, token: &OwnedDeliveryToken) -> Option<OutboxRecord> {
        let inner = self.inner.lock();
        inner.records.get(token).cloned()
    }
}

fn is_actionable(progress: OutboxProgress, now: OutboxTime) -> bool {
    match progress {
        OutboxProgress::Ready | OutboxProgress::Publishing(_) | OutboxProgress::Reconciling => true,
        OutboxProgress::RetryAt { due, .. } => due <= now,
        OutboxProgress::Published(_)
        | OutboxProgress::Quarantined(_)
        | OutboxProgress::DeadLettered => false,
    }
}

impl OutboxPort for SimOutboxStore {
    type Error = SimStoreError;

    async fn load_actionable(
        &self,
        origin: &OwnedStreamScope,
        now: OutboxTime,
        after: Option<&OwnedDeliveryToken>,
        limit: NonZeroUsize,
    ) -> Result<ActionableOutbox, Self::Error> {
        let (result, gate) = {
            let mut inner = self.inner.lock();
            let gate = inner.load_actionable_gate.take();
            if inner.fault == StoreFault::FailNextRead {
                inner.fault = StoreFault::None;
                (Err(SimStoreError("injected read error")), gate)
            } else {
                let authority = inner.epochs.get(origin).copied().flatten();
                let mut matching: Vec<OutboxRecord> = inner
                    .records
                    .iter()
                    .filter(|(token, record)| {
                        token.origin_scope() == origin
                            && after.is_none_or(|cursor| *token > cursor)
                            && is_actionable(record.head().progress(), now)
                    })
                    .map(|(_, record)| record.clone())
                    .collect();
                if let Some(foreign) = inner.inject_foreign_record_once.take() {
                    matching.push(foreign);
                }
                let has_more = matching.len() > limit.get();
                let page: Vec<OutboxRecord> = matching.into_iter().take(limit.get()).collect();
                let next_cursor = if has_more {
                    page.last().map(|record| record.intent().token().clone())
                } else {
                    None
                };
                (
                    Ok(ActionableOutbox::new(authority, page, next_cursor)),
                    gate,
                )
            }
        };
        self.reads.send_modify(|count| *count += 1);
        if let Some(gate) = gate {
            gate.enter_and_wait().await;
        }
        result
    }

    fn load_record(
        &self,
        token: &OwnedDeliveryToken,
    ) -> impl Future<Output = Result<OutboxSnapshot, Self::Error>> + Send {
        let mut inner = self.inner.lock();
        if inner.fault == StoreFault::FailNextLoadRecord {
            inner.fault = StoreFault::None;
            return ready(Err(SimStoreError("injected load_record error")));
        }
        let authority = inner.epochs.get(token.origin_scope()).copied().flatten();
        let record = inner.records.get(token).cloned();
        ready(Ok(OutboxSnapshot::new(authority, record)))
    }

    fn commit_claim(
        &self,
        write: &OutboxClaimWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        let mut inner = self.inner.lock();
        if let Some((scope, next_epoch)) = inner.advance_epoch_before_next_claim.take() {
            inner.epochs.insert(scope, next_epoch);
        }
        match inner.fault {
            StoreFault::FailNextClaim => {
                inner.fault = StoreFault::None;
                return ready(Err(SimStoreError("injected uncertain claim write error")));
            }
            StoreFault::ContendNextClaim => {
                inner.fault = StoreFault::None;
                return ready(Ok(OutboxCommit::Contended));
            }
            _ => {}
        }
        let origin = write.token().origin_scope();
        let authority = inner.epochs.get(origin).copied().flatten();
        let Some(current) = inner.records.get(write.token()).cloned() else {
            return ready(Ok(OutboxCommit::Refused(OutboxRefusal::WrongIntent)));
        };
        let check_epoch = match inner.fence_mode {
            EpochFenceMode::Enforced => authority,
            EpochFenceMode::BrokenIgnored => Some(write.next_epoch()),
        };
        if let Err(refusal) = write.check(origin, check_epoch, current.head()) {
            return ready(Ok(OutboxCommit::Refused(refusal)));
        }
        let next_record = match OutboxRecord::new(
            current.intent().clone(),
            write.next_head(),
            write.next_attempts(),
        ) {
            Ok(record) => record,
            Err(refusal) => return ready(Ok(OutboxCommit::Refused(refusal))),
        };
        inner.records.insert(write.token().clone(), next_record);
        ready(Ok(OutboxCommit::Applied))
    }

    fn commit_progress(
        &self,
        write: &OutboxProgressWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        let mut inner = self.inner.lock();
        match inner.fault {
            StoreFault::FailNextProgress => {
                inner.fault = StoreFault::None;
                return ready(Err(SimStoreError(
                    "injected uncertain progress write error",
                )));
            }
            StoreFault::ContendNextProgress => {
                inner.fault = StoreFault::None;
                return ready(Ok(OutboxCommit::Contended));
            }
            _ => {}
        }
        let origin = write.token().origin_scope();
        let authority = inner.epochs.get(origin).copied().flatten();
        let Some(current) = inner.records.get(write.token()).cloned() else {
            return ready(Ok(OutboxCommit::Refused(OutboxRefusal::WrongIntent)));
        };
        let check_epoch = match inner.fence_mode {
            EpochFenceMode::Enforced => authority,
            EpochFenceMode::BrokenIgnored => Some(write.next_epoch()),
        };
        if let Err(refusal) = write.check(origin, check_epoch, current.head()) {
            return ready(Ok(OutboxCommit::Refused(refusal)));
        }
        let next_record = match OutboxRecord::new(
            current.intent().clone(),
            write.next_head(),
            write.attempts(),
        ) {
            Ok(record) => record,
            Err(refusal) => return ready(Ok(OutboxCommit::Refused(refusal))),
        };
        inner.records.insert(write.token().clone(), next_record);
        ready(Ok(OutboxCommit::Applied))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GateReleaseState {
    Held,
    Released,
}

struct PublishGate {
    arrived: watch::Sender<usize>,
    release: watch::Sender<GateReleaseState>,
}

impl PublishGate {
    fn manual() -> Arc<Self> {
        let (arrived, _) = watch::channel(0);
        let (release, _) = watch::channel(GateReleaseState::Held);
        Arc::new(Self { arrived, release })
    }

    async fn enter_and_wait(&self) {
        let mut release_rx = self.release.subscribe();
        self.arrived.send_modify(|count| *count += 1);
        let _released = release_rx
            .wait_for(|state| *state == GateReleaseState::Released)
            .await
            .expect("gate release watch stays open");
    }

    async fn wait_arrivals(&self, target: usize) {
        let mut rx = self.arrived.subscribe();
        let _arrived = rx
            .wait_for(|count| *count >= target)
            .await
            .expect("gate arrivals watch stays open");
    }

    fn release_all(&self) {
        self.release.send_replace(GateReleaseState::Released);
    }
}

#[derive(Clone, Debug)]
enum PublishScriptAction {
    Return(Result<PublicationOutcome, SimTransportError>),
    Panic(&'static str),
}

struct SimOutboxTransport {
    publish_default: Mutex<Result<PublicationOutcome, SimTransportError>>,
    publish_script: Mutex<VecDeque<PublishScriptAction>>,
    reconcile_default: Mutex<Result<ReconciliationOutcome, SimTransportError>>,
    reconcile_script: Mutex<VecDeque<Result<ReconciliationOutcome, SimTransportError>>>,
    gate: Mutex<Option<Arc<PublishGate>>>,
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    publish_calls: AtomicUsize,
    reconcile_calls: AtomicUsize,
    published_dispatches: Mutex<Vec<OutboxDispatch>>,
    reconciled_dispatches: Mutex<Vec<OutboxDispatch>>,
}

impl SimOutboxTransport {
    fn confirming(confirmation: PublicationConfirmation) -> Self {
        Self {
            publish_default: Mutex::new(Ok(PublicationOutcome::Confirmed(confirmation))),
            publish_script: Mutex::new(VecDeque::new()),
            reconcile_default: Mutex::new(Ok(ReconciliationOutcome::Unknown)),
            reconcile_script: Mutex::new(VecDeque::new()),
            gate: Mutex::new(None),
            in_flight: AtomicUsize::new(0),
            peak_in_flight: AtomicUsize::new(0),
            publish_calls: AtomicUsize::new(0),
            reconcile_calls: AtomicUsize::new(0),
            published_dispatches: Mutex::new(Vec::new()),
            reconciled_dispatches: Mutex::new(Vec::new()),
        }
    }

    fn push_publish(&self, outcome: Result<PublicationOutcome, SimTransportError>) {
        let mut script = self.publish_script.lock();
        script.push_back(PublishScriptAction::Return(outcome));
    }

    fn push_publish_panic(&self, message: &'static str) {
        let mut script = self.publish_script.lock();
        script.push_back(PublishScriptAction::Panic(message));
    }

    fn push_reconcile(&self, outcome: Result<ReconciliationOutcome, SimTransportError>) {
        let mut script = self.reconcile_script.lock();
        script.push_back(outcome);
    }

    fn set_gate(&self, gate: Option<Arc<PublishGate>>) {
        let mut slot = self.gate.lock();
        *slot = gate;
    }

    fn current_in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    fn peak_in_flight(&self) -> usize {
        self.peak_in_flight.load(Ordering::Acquire)
    }

    fn publish_calls(&self) -> usize {
        self.publish_calls.load(Ordering::Acquire)
    }

    fn published_dispatches(&self) -> Vec<OutboxDispatch> {
        let dispatches = self.published_dispatches.lock();
        dispatches.clone()
    }

    fn reconciled_dispatches(&self) -> Vec<OutboxDispatch> {
        let dispatches = self.reconciled_dispatches.lock();
        dispatches.clone()
    }
}

struct InFlightCounterGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightCounterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl OutboxTransportPort for SimOutboxTransport {
    type Error = SimTransportError;

    async fn publish(&self, dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Self::Error> {
        let current = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        let _counter_guard = InFlightCounterGuard(&self.in_flight);
        let _previous =
            self.peak_in_flight
                .try_update(Ordering::AcqRel, Ordering::Acquire, |peak| {
                    Some(peak.max(current))
                });
        self.publish_calls.fetch_add(1, Ordering::AcqRel);
        {
            let mut recorded = self.published_dispatches.lock();
            recorded.push(dispatch.clone());
        }

        let gate = {
            let slot = self.gate.lock();
            slot.clone()
        };
        if let Some(gate) = gate {
            gate.enter_and_wait().await;
        }

        let action = {
            let mut script = self.publish_script.lock();
            script.pop_front()
        };
        match action {
            Some(PublishScriptAction::Return(outcome)) => outcome,
            Some(PublishScriptAction::Panic(message)) => panic!("{message}"),
            None => {
                let default = self.publish_default.lock();
                default.clone()
            }
        }
    }

    fn reconcile(
        &self,
        dispatch: &OutboxDispatch,
    ) -> impl Future<Output = Result<ReconciliationOutcome, Self::Error>> + Send {
        self.reconcile_calls.fetch_add(1, Ordering::AcqRel);
        {
            let mut recorded = self.reconciled_dispatches.lock();
            recorded.push(dispatch.clone());
        }
        let outcome = {
            let mut script = self.reconcile_script.lock();
            if let Some(next) = script.pop_front() {
                next
            } else {
                let default = self.reconcile_default.lock();
                default.clone()
            }
        };
        ready(outcome)
    }
}

fn assert_port_traits<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn public_outbox_types_are_send_sync_unpin_static() {
    assert_port_traits::<OwnedStreamScope>();
    assert_port_traits::<OwnedDeliveryToken>();
    assert_port_traits::<OwnedOutboxRoute>();
    assert_port_traits::<OutboxDraft>();
    assert_port_traits::<OwnedOutboxIntent>();
    assert_port_traits::<OwnedOutboxStamp>();
    assert_port_traits::<OwnedOutboxHead>();
    assert_port_traits::<OutboxRecord>();
    assert_port_traits::<OutboxClaimWrite>();
    assert_port_traits::<OutboxProgressWrite>();
    assert_port_traits::<ActionableOutbox>();
    assert_port_traits::<OutboxSnapshot>();
    assert_port_traits::<OutboxCommit>();
    assert_port_traits::<OutboxDispatch>();
    assert_port_traits::<PublicationOutcome>();
    assert_port_traits::<ReconciliationOutcome>();
    assert_port_traits::<SystemOutboxClock>();
    assert_port_traits::<FixedOutboxClock>();
    assert_port_traits::<TerminalPoisonDisposition>();
    assert_port_traits::<OutboxRetryPolicy>();
    assert_port_traits::<OutboxConfigError>();
    assert_port_traits::<OutboxRelayConfig>();
    assert_port_traits::<OutboxItemFailure<io::Error, io::Error>>();
    assert_port_traits::<OutboxCycleReport<io::Error, io::Error>>();
    assert_port_traits::<OutboxRelayError<io::Error>>();
    assert_port_traits::<OutboxShutdownReason>();
    assert_port_traits::<OutboxShutdownReport>();
    assert_port_traits::<OutboxRelayHandle>();
    assert_port_traits::<OutboxRelay<SimOutboxStore, SimOutboxTransport>>();
}

#[test]
fn retry_policy_validates_bounds_and_saturates_backoff() {
    let default_policy = OutboxRetryPolicy::default();
    assert_eq!(default_policy, OutboxRetryPolicy::standard());
    assert_eq!(default_policy.max_attempts().get(), 5);
    assert_eq!(default_policy.initial_backoff(), Duration::from_millis(100));
    assert_eq!(default_policy.max_backoff(), Duration::from_secs(30));
    assert_eq!(
        default_policy.terminal_refusal(),
        TerminalPoisonDisposition::Quarantine
    );
    assert_eq!(
        default_policy.backoff_for_attempt(1),
        Duration::from_millis(100)
    );
    assert_eq!(
        default_policy.backoff_for_attempt(2),
        Duration::from_millis(200)
    );
    assert_eq!(
        default_policy.backoff_for_attempt(u32::MAX),
        Duration::from_secs(30)
    );
    assert_eq!(
        default_policy.deadline_after(OutboxTime::from_unix_millis(u64::MAX - 50), 1),
        OutboxTime::from_unix_millis(u64::MAX)
    );
    assert_eq!(
        OutboxRetryPolicy::new(
            NonZeroU32::new(3).expect("non-zero"),
            Duration::from_secs(5),
            Duration::from_secs(1),
            TerminalPoisonDisposition::DeadLetter,
        ),
        Err(OutboxConfigError::BackoffInverted)
    );
}

#[test]
fn relay_config_and_clocks_validate_bounds() {
    let default_config = OutboxRelayConfig::default();
    assert_eq!(default_config, OutboxRelayConfig::standard());
    assert_eq!(default_config.max_in_flight().get(), 16);
    assert_eq!(default_config.batch_limit().get(), 64);
    assert_eq!(default_config.poll_interval(), Duration::from_millis(100));
    assert_eq!(default_config.ack_timeout(), Duration::from_secs(5));
    assert_eq!(
        default_config.with_poll_interval(Duration::ZERO),
        Err(OutboxConfigError::ZeroPollInterval)
    );
    assert_eq!(
        default_config.with_ack_timeout(Duration::ZERO),
        Err(OutboxConfigError::ZeroAckTimeout)
    );

    let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(1_000));
    assert_eq!(clock.now(), OutboxTime::from_unix_millis(1_000));
    clock.advance(Duration::from_millis(250));
    assert_eq!(clock.now(), OutboxTime::from_unix_millis(1_250));
    clock.advance(Duration::MAX);
    assert_eq!(clock.now(), OutboxTime::from_unix_millis(u64::MAX));
    clock.set(OutboxTime::from_unix_millis(42));
    assert_eq!(clock.now(), OutboxTime::from_unix_millis(42));
    assert!(SystemOutboxClock.now().unix_millis() > 0);
}

#[test]
fn outbox_record_rejects_mismatched_intent_revision_and_attempts() {
    let origin = origin_scope(b"order-1");
    let durable = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    let other_token = token_for(&origin, 99);

    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::ready(other_token, epoch(1)),
            0,
        ),
        Err(OutboxRefusal::WrongIntent)
    );
    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(durable.token().clone(), epoch(1), 1),
                OutboxProgress::Ready,
            ),
            0,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Ready,
        })
    );
    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::ready(durable.token().clone(), epoch(1)),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Ready,
        })
    );
    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(durable.token().clone(), epoch(1), 0),
                OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
        })
    );
    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(durable.token().clone(), epoch(1), 1),
                OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
            ),
            0,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
        })
    );
    assert_eq!(
        OutboxRecord::new(
            durable,
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(token_for(&origin, 0), epoch(1), 5),
                OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(
                    PriorPublication::Unresolved
                )),
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(
                PriorPublication::Unresolved
            )),
        })
    );
}

#[test]
fn outbox_record_enforces_route_support_matrix() {
    let origin = origin_scope(b"order-route-matrix");
    let durable = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    assert_eq!(
        OutboxRecord::new(
            durable.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(durable.token().clone(), epoch(1), 2),
                OutboxProgress::Published(PublicationConfirmation::TransportAccepted),
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Published(PublicationConfirmation::TransportAccepted),
        })
    );
    assert_eq!(
        OutboxRecord::new(
            durable,
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(token_for(&origin, 0), epoch(1), 2),
                OutboxProgress::Reconciling,
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Reconciling,
        })
    );

    let reconciled = external_intent(&origin, 1, ExternalEffectContract::Reconciled);
    assert_eq!(
        OutboxRecord::new(
            reconciled.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(reconciled.token().clone(), epoch(1), 2),
                OutboxProgress::Publishing(PriorPublication::Unresolved),
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Publishing(PriorPublication::Unresolved),
        })
    );
    assert_eq!(
        OutboxRecord::new(
            reconciled.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(reconciled.token().clone(), epoch(1), 2),
                OutboxProgress::RetryAt {
                    due: OutboxTime::from_unix_millis(100),
                    prior: PriorPublication::Unresolved,
                },
            ),
            1,
        ),
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::RetryAt {
                due: OutboxTime::from_unix_millis(100),
                prior: PriorPublication::Unresolved,
            },
        })
    );
    assert!(
        OutboxRecord::new(
            reconciled.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(reconciled.token().clone(), epoch(1), 2),
                OutboxProgress::Quarantined(OutboxQuarantine::Unresolved),
            ),
            1,
        )
        .is_ok()
    );
    assert!(
        OutboxRecord::new(
            reconciled,
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(token_for(&origin, 1), epoch(1), u64::MAX),
                OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(
                    PriorPublication::Unresolved
                )),
            ),
            1,
        )
        .is_ok()
    );
}

#[test]
fn write_proposal_check_enforces_exact_layer_2a_precedence() {
    let origin = origin_scope(b"order-check");
    let wrong_origin = origin_scope(b"other-order");
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    let head = OwnedOutboxHead::ready(intent.token().clone(), epoch(1));
    let intent_view = intent.as_intent();
    let head_view = head.as_head();
    let machine = OutboxRelayMachine::new(&intent_view, epoch(1));
    let authority = OutboxAuthority::new(origin.as_scope(), Some(epoch(1)));
    let OutboxDecision::Claim(claim) = machine
        .decide(
            authority,
            &head_view,
            OutboxEvent::Claim {
                now: OutboxTime::from_unix_millis(10),
            },
        )
        .expect("claim decision")
    else {
        panic!("expected Claim decision");
    };
    let write = OutboxClaimWrite::from_claim(claim, 0);

    let wrong_token_head = OwnedOutboxHead::ready(token_for(&origin, 9), epoch(1));
    let superseded_head = OwnedOutboxHead::new(
        OwnedOutboxStamp::new(intent.token().clone(), epoch(1), 1),
        OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
    );

    assert_eq!(
        write.check(&wrong_origin, Some(epoch(2)), &wrong_token_head),
        Err(OutboxRefusal::WrongAuthorityScope)
    );
    assert!(matches!(
        write.check(&origin, Some(epoch(2)), &wrong_token_head),
        Err(OutboxRefusal::EpochFenced(mismatch)) if mismatch.current() == Some(epoch(2))
    ));
    assert_eq!(
        write.check(&origin, Some(epoch(1)), &wrong_token_head),
        Err(OutboxRefusal::WrongIntent)
    );
    assert_eq!(
        write.check(&origin, Some(epoch(1)), &superseded_head),
        Err(OutboxRefusal::SupersededWrite)
    );
    assert_eq!(write.check(&origin, Some(epoch(1)), &head), Ok(()));
}

#[tokio::test]
async fn out02_semaphore_bounds_concurrent_in_flight_publications() {
    let origin = origin_scope(b"order-sem");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    for ordinal in 0..50 {
        store.insert_ready(
            durable_intent(&origin, ordinal, PublicationAck::RecipientCommitted),
            epoch(1),
        );
    }

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let gate = PublishGate::manual();
    transport.set_gate(Some(Arc::clone(&gate)));

    let config = OutboxRelayConfig::standard()
        .with_max_in_flight(NonZeroUsize::new(3).expect("non-zero"))
        .with_batch_limit(NonZeroUsize::new(64).expect("non-zero"));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);
    let drain_relay = relay.clone();
    let drain_origin = origin.clone();
    let drain_task = tokio::spawn(async move {
        drain_relay
            .drain_origin(&drain_origin, epoch(1), OutboxTime::from_unix_millis(1_000))
            .await
    });

    // All 3 permits enter publish() and stay blocked; yielding proves tasks 4..50 stay gated.
    gate.wait_arrivals(3).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(transport.current_in_flight(), 3);
    assert_eq!(transport.publish_calls(), 3);
    assert_eq!(transport.peak_in_flight(), 3);

    transport.set_gate(None);
    gate.release_all();

    let report = drain_task
        .await
        .expect("drain task joins")
        .expect("drain succeeds");
    assert_eq!(report.inspected, 50);
    assert_eq!(report.published, 50);
    assert_eq!(report.failures.len(), 0);
    assert_eq!(transport.peak_in_flight(), 3);
    assert_eq!(transport.publish_calls(), 50);
    assert_eq!(transport.published_dispatches().len(), 50);
}

#[tokio::test]
async fn out02_cursor_pagination_prevents_head_of_line_starvation() {
    let origin = origin_scope(b"order-cursor");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));

    for ordinal in 0..64 {
        let intent = external_intent(&origin, ordinal, ExternalEffectContract::Reconciled);
        let head = OwnedOutboxHead::new(
            OwnedOutboxStamp::new(intent.token().clone(), epoch(1), 2),
            OutboxProgress::Reconciling,
        );
        store.insert_record(OutboxRecord::new(intent, head, 1).expect("valid reconciling"));
    }
    for ordinal in 64..70 {
        store.insert_ready(
            durable_intent(&origin, ordinal, PublicationAck::RecipientCommitted),
            epoch(1),
        );
    }

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let config =
        OutboxRelayConfig::standard().with_batch_limit(NonZeroUsize::new(64).expect("non-zero"));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let first_page = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("first page succeeds");
    assert_eq!(first_page.inspected, 64);
    assert_eq!(first_page.awaiting, 64);
    assert_eq!(first_page.published, 0);

    let second_page = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("second page drains tail intents without starvation");
    assert_eq!(second_page.inspected, 6);
    assert_eq!(second_page.published, 6);
    for ordinal in 64..70 {
        let record = store
            .record(&token_for(&origin, ordinal))
            .expect("tail record present");
        assert_eq!(
            record.head().progress(),
            OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
        );
    }

    // Next cycle wraps back to the beginning of the stream cleanly.
    let wrapped = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("wrapped page succeeds");
    assert_eq!(wrapped.inspected, 64);
    assert_eq!(wrapped.awaiting, 64);
}

#[tokio::test]
async fn out02_cooperative_yielding_allows_sibling_task_progress() {
    let origin = origin_scope(b"order-yield");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    for ordinal in 0..32 {
        store.insert_ready(
            durable_intent(&origin, ordinal, PublicationAck::RecipientCommitted),
            epoch(1),
        );
    }

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));

    let sibling_ticks = Arc::new(AtomicUsize::new(0));
    let ticks_during_drain = Arc::clone(&sibling_ticks);
    let sibling = tokio::spawn(async move {
        for _ in 0..16 {
            ticks_during_drain.fetch_add(1, Ordering::AcqRel);
            tokio::task::yield_now().await;
        }
    });

    let report = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("drain succeeds");
    let ticks_observed_immediately = sibling_ticks.load(Ordering::Acquire);
    sibling.await.expect("sibling finishes");

    assert_eq!(report.published, 32);
    assert!(
        ticks_observed_immediately > 0,
        "sibling task must run cooperatively during backlog drain"
    );
}

#[tokio::test]
async fn out04_uncertain_or_contended_claim_never_authorizes_publish() {
    let origin = origin_scope(b"order-claim-fail");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    store.set_fault(StoreFault::FailNextClaim);

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));

    let uncertain = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("uncertain claim is conserved in report");
    assert_eq!(uncertain.uncertain, 1);
    assert_eq!(transport.publish_calls(), 0);
    assert!(matches!(
        uncertain.failures.as_slice(),
        [OutboxItemFailure::StoreWrite { token, cause }]
            if *token == token_for(&origin, 0) && *cause == SimStoreError("injected uncertain claim write error")
    ));

    store.set_fault(StoreFault::ContendNextClaim);
    let contended = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("contended claim is reported cleanly");
    assert_eq!(contended.contended, 1);
    assert_eq!(transport.publish_calls(), 0);
    assert!(contended.failures.is_empty());
}

#[tokio::test]
async fn out04_await_acknowledgement_persists_until_confirm_or_ack_timeout() {
    let origin = origin_scope(b"order-ack");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    store.insert_ready(
        durable_intent(&origin, 1, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_millis(500))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let initial = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("initial drain enters awaiting ack");
    assert_eq!(initial.awaiting, 2);
    assert_eq!(initial.published, 0);
    assert_eq!(transport.publish_calls(), 2);

    // Polling before ack_timeout does not clobber AwaitingAck or re-publish.
    let before_timeout = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_499))
        .await
        .expect("poll before ack_timeout");
    assert_eq!(before_timeout.awaiting, 2);
    assert_eq!(transport.publish_calls(), 2);

    // Late confirm_publication settles token 0 to Published(RecipientCommitted).
    let stamp0 = store
        .record(&token_for(&origin, 0))
        .expect("record 0")
        .head()
        .stamp()
        .clone();
    let confirmed = relay
        .confirm_publication(
            &stamp0,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(1),
            OutboxTime::from_unix_millis(1_499),
        )
        .await
        .expect("late confirm succeeds");
    assert_eq!(confirmed.published, 1);
    assert_eq!(
        store
            .record(&token_for(&origin, 0))
            .expect("record 0")
            .head()
            .progress(),
        OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
    );

    // At ack_timeout, token 1 recovers via OutboxEvent::Recover -> RetryAt { due: now, prior: Unresolved }.
    let timed_out = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_500))
        .await
        .expect("timeout triggers recovery");
    assert_eq!(timed_out.retried, 1);
    assert_eq!(
        store
            .record(&token_for(&origin, 1))
            .expect("record 1")
            .head()
            .progress(),
        OutboxProgress::RetryAt {
            due: OutboxTime::from_unix_millis(1_500),
            prior: PriorPublication::Unresolved,
        }
    );

    // Next drain retries token 1 and confirms RecipientCommitted.
    transport.push_publish(Ok(PublicationOutcome::Confirmed(
        PublicationConfirmation::RecipientCommitted,
    )));
    let retried = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_500))
        .await
        .expect("retry succeeds");
    assert_eq!(retried.published, 1);
    assert_eq!(
        store
            .record(&token_for(&origin, 1))
            .expect("record 1")
            .attempts(),
        2
    );
}

#[tokio::test]
async fn out04_early_confirm_during_in_flight_publish_settles_without_leaking_awaiting_ack() {
    let origin = origin_scope(b"order-early-ack");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let gate = PublishGate::manual();
    transport.set_gate(Some(Arc::clone(&gate)));

    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));
    let drain_relay = relay.clone();
    let drain_origin = origin.clone();
    let drain_task = tokio::spawn(async move {
        drain_relay
            .drain_origin(&drain_origin, epoch(1), OutboxTime::from_unix_millis(1_000))
            .await
    });

    gate.wait_arrivals(1).await;
    let stamp = store
        .record(&token_for(&origin, 0))
        .expect("claimed record")
        .head()
        .stamp()
        .clone();
    let early = relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(1),
            OutboxTime::from_unix_millis(1_005),
        )
        .await
        .expect("early confirm settles row");
    assert_eq!(early.published, 1);

    gate.release_all();
    let drain_report = drain_task
        .await
        .expect("drain task joins")
        .expect("drain succeeds");
    assert_eq!(drain_report.awaiting, 1);
    assert_eq!(
        store
            .record(&token_for(&origin, 0))
            .expect("record settled")
            .head()
            .progress(),
        OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
    );

    // Subsequent drain sees zero actionable items.
    let clean = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_010))
        .await
        .expect("clean drain");
    assert_eq!(clean.inspected, 0);
    assert_eq!(clean.awaiting, 0);
}

#[tokio::test]
async fn out04_overlapping_drain_skips_in_flight_and_cold_restart_recovers_unresolved() {
    let origin = origin_scope(b"order-overlap");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let gate = PublishGate::manual();
    transport.set_gate(Some(Arc::clone(&gate)));

    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));
    let first_relay = relay.clone();
    let first_origin = origin.clone();
    let first = tokio::spawn(async move {
        first_relay
            .drain_origin(&first_origin, epoch(1), OutboxTime::from_unix_millis(500))
            .await
    });

    gate.wait_arrivals(1).await;
    let overlapping = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(500))
        .await
        .expect("overlapping drain skips in-flight token");
    assert_eq!(overlapping.inspected, 1);
    assert_eq!(overlapping.published, 0);
    assert_eq!(transport.publish_calls(), 1);

    gate.release_all();
    let first_report = first
        .await
        .expect("first drain joins")
        .expect("first drain succeeds");
    assert_eq!(first_report.awaiting, 1);

    // Simulate process restart: fresh OutboxRelay instance has empty active table while row sits in Publishing.
    let restarted_transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let restarted = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&restarted_transport));
    let recovered = restarted
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(600))
        .await
        .expect("cold restart recovers crashed Publishing row");
    assert_eq!(recovered.retried, 1);
    assert_eq!(
        store
            .record(&token_for(&origin, 0))
            .expect("recovered record")
            .head()
            .progress(),
        OutboxProgress::RetryAt {
            due: OutboxTime::from_unix_millis(600),
            prior: PriorPublication::Unresolved,
        }
    );
}

#[tokio::test]
async fn out06_attempts_immune_to_reconciliation_failovers() {
    let origin = origin_scope(b"order-reconcile-attempts");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));

    let ext = external_intent(&origin, 0, ExternalEffectContract::Reconciled);
    store.insert_ready(ext.clone(), epoch(1));

    let retry = OutboxRetryPolicy::new(
        NonZeroU32::new(2).expect("non-zero"),
        Duration::from_millis(50),
        Duration::from_millis(200),
        TerminalPoisonDisposition::DeadLetter,
    )
    .expect("valid retry policy");
    let config = OutboxRelayConfig::standard().with_retry(retry);
    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::ExternalEffectConfirmed,
    ));
    transport.push_publish(Ok(PublicationOutcome::Uncertain));
    transport.push_reconcile(Ok(ReconciliationOutcome::Unknown));
    transport.push_reconcile(Ok(ReconciliationOutcome::ProvenNeverApplied));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let r1 = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("epoch 1 uncertain -> Reconciling");
    assert_eq!(r1.reconciling, 1);
    assert_eq!(store.record(ext.token()).expect("ext").attempts(), 1);

    store.set_epoch(origin.clone(), Some(epoch(2)));
    let r2 = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(110))
        .await
        .expect("epoch 2 TakeReconciliation -> Unknown");
    assert_eq!(r2.awaiting, 1);
    assert_eq!(store.record(ext.token()).expect("ext").attempts(), 1);

    store.set_epoch(origin.clone(), Some(epoch(3)));
    let r3 = relay
        .drain_origin(&origin, epoch(3), OutboxTime::from_unix_millis(120))
        .await
        .expect(
            "epoch 3 TakeReconciliation -> ProvenNeverApplied retries because attempts == 1 < 2",
        );
    assert_eq!(r3.retried, 1);
    let after_reconcile = store.record(ext.token()).expect("ext");
    assert_eq!(after_reconcile.attempts(), 1);
    assert!(after_reconcile.head().stamp().revision() > 3);
    assert_eq!(
        after_reconcile.head().progress(),
        OutboxProgress::RetryAt {
            due: OutboxTime::from_unix_millis(170),
            prior: PriorPublication::NoUnresolvedAttempt,
        }
    );
}

#[tokio::test]
async fn out06_poison_disposition_conserves_unresolved_and_recorded_rejection() {
    let origin = origin_scope(b"order-poison");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(3)));

    let retry = OutboxRetryPolicy::new(
        NonZeroU32::new(2).expect("non-zero"),
        Duration::from_millis(50),
        Duration::from_millis(200),
        TerminalPoisonDisposition::DeadLetter,
    )
    .expect("valid retry policy");
    let config = OutboxRelayConfig::standard().with_retry(retry);
    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    // 1. RecordedRejection terminates immediately without retry -> DeadLettered under DeadLetter policy.
    let rejected_intent = durable_intent(&origin, 1, PublicationAck::RecipientCommitted);
    store.insert_ready(rejected_intent.clone(), epoch(3));
    transport.push_publish(Ok(PublicationOutcome::Refused(
        PublicationRefusal::RecordedRejection,
    )));
    let rej_report = relay
        .drain_origin(&origin, epoch(3), OutboxTime::from_unix_millis(130))
        .await
        .expect("recorded rejection terminates without retry");
    assert_eq!(rej_report.dead_lettered, 1);
    assert_eq!(
        store
            .record(rejected_intent.token())
            .expect("rejected")
            .head()
            .progress(),
        OutboxProgress::DeadLettered
    );

    // 2. Prior Unresolved + Attempt refusal at max_attempts forces Quarantine (NEVER DeadLetter!).
    let unresolved_intent = durable_intent(&origin, 2, PublicationAck::RecipientCommitted);
    store.insert_record(
        OutboxRecord::new(
            unresolved_intent.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(unresolved_intent.token().clone(), epoch(3), 2),
                OutboxProgress::RetryAt {
                    due: OutboxTime::from_unix_millis(130),
                    prior: PriorPublication::Unresolved,
                },
            ),
            1,
        )
        .expect("valid unresolved retry"),
    );
    transport.push_publish(Ok(PublicationOutcome::Refused(PublicationRefusal::Attempt)));
    let poison_report = relay
        .drain_origin(&origin, epoch(3), OutboxTime::from_unix_millis(130))
        .await
        .expect("unresolved attempt refusal quarantines instead of dead-lettering");
    assert_eq!(poison_report.quarantined, 1);
    assert_eq!(poison_report.dead_lettered, 0);
    assert_eq!(
        store
            .record(unresolved_intent.token())
            .expect("poisoned")
            .head()
            .progress(),
        OutboxProgress::Quarantined(OutboxQuarantine::Poison(PriorPublication::Unresolved))
    );

    // 3. RetryAt { prior: Unresolved } already at max_attempts uses QuarantineRetry immediately.
    let exhausted_intent = durable_intent(&origin, 3, PublicationAck::RecipientCommitted);
    store.insert_record(
        OutboxRecord::new(
            exhausted_intent.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(exhausted_intent.token().clone(), epoch(3), 4),
                OutboxProgress::RetryAt {
                    due: OutboxTime::from_unix_millis(130),
                    prior: PriorPublication::Unresolved,
                },
            ),
            2,
        )
        .expect("valid exhausted retry"),
    );
    let calls_before = transport.publish_calls();
    let quarantine_retry = relay
        .drain_origin(&origin, epoch(3), OutboxTime::from_unix_millis(130))
        .await
        .expect("QuarantineRetry transitions without re-publishing");
    assert_eq!(quarantine_retry.quarantined, 1);
    assert_eq!(transport.publish_calls(), calls_before);
    assert_eq!(
        store
            .record(exhausted_intent.token())
            .expect("quarantined")
            .head()
            .progress(),
        OutboxProgress::Quarantined(OutboxQuarantine::Unresolved)
    );
}

#[tokio::test]
async fn out07_reconciled_external_route_failover_fencing_and_revision_exhaustion() {
    let origin = origin_scope(b"order-reconcile");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    let intent = external_intent(&origin, 0, ExternalEffectContract::Reconciled);
    store.insert_ready(intent.clone(), epoch(1));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::ExternalEffectConfirmed,
    ));
    transport.push_publish(Err(SimTransportError("timeout after socket write")));
    transport.push_reconcile(Ok(ReconciliationOutcome::ConfirmedApplied));

    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));

    let first = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("transport error conserved and transitions to Reconciling");
    assert_eq!(first.reconciling, 1);
    assert!(matches!(
        first.failures.as_slice(),
        [OutboxItemFailure::Transport { token, cause }]
            if token == intent.token() && *cause == SimTransportError("timeout after socket write")
    ));

    // Epoch transfers to 2: stale epoch 1 is fenced before touching transport.
    store.set_epoch(origin.clone(), Some(epoch(2)));
    let fenced = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(110))
        .await
        .expect("stale epoch fenced");
    assert_eq!(fenced.fenced, 1);
    assert_eq!(fenced.fenced_by, Some(Some(epoch(2))));
    assert_eq!(transport.reconciled_dispatches().len(), 0);

    // Epoch 2 takes reconciliation, passing the updated (epoch 2, rev 3) dispatch to reconcile().
    let confirmed = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(120))
        .await
        .expect("epoch 2 reconciles and confirms");
    assert_eq!(confirmed.published, 1);
    let reconciled = transport.reconciled_dispatches();
    assert_eq!(reconciled.len(), 1);
    assert_eq!(reconciled[0].epoch(), epoch(2));
    assert_eq!(reconciled[0].revision(), 3);
    assert_eq!(
        store
            .record(intent.token())
            .expect("published")
            .head()
            .progress(),
        OutboxProgress::Published(PublicationConfirmation::ExternalEffectConfirmed)
    );

    // Revision exhaustion on TakeReconciliation at u64::MAX - 1 quarantines without querying transport.
    let exhausted = external_intent(&origin, 1, ExternalEffectContract::Reconciled);
    store.insert_record(
        OutboxRecord::new(
            exhausted.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(exhausted.token().clone(), epoch(1), u64::MAX - 1),
                OutboxProgress::Reconciling,
            ),
            1,
        )
        .expect("valid near-max reconciling record"),
    );
    let rev_report = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(130))
        .await
        .expect("revision exhaustion quarantines cleanly");
    assert_eq!(rev_report.quarantined, 1);
    assert_eq!(transport.reconciled_dispatches().len(), 1);
    assert_eq!(
        store
            .record(exhausted.token())
            .expect("revision exhausted")
            .head()
            .progress(),
        OutboxProgress::Quarantined(OutboxQuarantine::RevisionExhausted(
            PriorPublication::Unresolved
        ))
    );
}

#[tokio::test]
async fn spawn_origin_graceful_close_pristine_idle_and_epoch_fencing() {
    let origin = origin_scope(b"order-worker");
    let store = Arc::new(SimOutboxStore::new());
    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let gate = PublishGate::manual();
    transport.set_gate(Some(Arc::clone(&gate)));

    let config = OutboxRelayConfig::standard()
        .with_poll_interval(Duration::from_millis(10))
        .expect("non-zero poll interval");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);
    let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(5_000));

    // Pristine origin (authority_epoch == None, no records): worker stays alive without fencing.
    let handle = relay.spawn_origin(origin.clone(), epoch(1), clock.clone());
    store.wait_reads(2).await;

    // Initialize epoch 1 + enqueue intent + wake -> publish blocks at manual gate.
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    handle.wake();
    gate.wait_arrivals(1).await;

    // Request close while in-flight batch is active; release gate and confirm clean settlement.
    let close_task = tokio::spawn(async move { handle.close().await });
    tokio::task::yield_now().await;
    gate.release_all();

    let report = close_task
        .await
        .expect("close join")
        .expect("worker exits cleanly");
    assert_eq!(report.reason, OutboxShutdownReason::Closed);
    assert_eq!(report.published, 1);
    assert!(report.cycles >= 2);
    assert_eq!(
        store
            .record(&token_for(&origin, 0))
            .expect("published before shutdown")
            .head()
            .progress(),
        OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
    );

    // Second worker stops automatically with EpochFenced when authority advances to epoch 2.
    transport.set_gate(None);
    store.set_epoch(origin.clone(), Some(epoch(2)));
    let reads_before = store.read_count();
    let fenced_handle = relay.spawn_origin(origin, epoch(1), clock);
    store.wait_reads(reads_before + 1).await;
    tokio::task::yield_now().await;
    let fenced_report = fenced_handle.close().await.expect("fenced worker joins");
    assert_eq!(
        fenced_report.reason,
        OutboxShutdownReason::EpochFenced {
            observed: Some(epoch(2)),
        }
    );
}

#[tokio::test]
async fn defect_inversion_store_ignoring_epoch_fence_fails_fencing_check() {
    let origin = origin_scope(b"order-invert-fence");
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);

    // Control: enforced store fences mid-batch epoch advance before transport.publish runs.
    let enforced = Arc::new(SimOutboxStore::with_fence_mode(EpochFenceMode::Enforced));
    enforced.set_epoch(origin.clone(), Some(epoch(1)));
    enforced.insert_ready(intent.clone(), epoch(1));
    enforced.advance_epoch_before_next_claim(origin.clone(), Some(epoch(2)));
    let enforced_transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let enforced_relay =
        OutboxRelay::standard(Arc::clone(&enforced), Arc::clone(&enforced_transport));
    let enforced_report = enforced_relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(10))
        .await
        .expect("enforced relay returns fenced report");
    assert_eq!(enforced_report.fenced, 1);
    assert_eq!(enforced_report.fenced_by, Some(Some(epoch(2))));
    assert_eq!(enforced_transport.publish_calls(), 0);
    assert_eq!(
        enforced
            .record(intent.token())
            .expect("unchanged")
            .head()
            .progress(),
        OutboxProgress::Ready
    );

    // Defect inversion: a broken store ignoring HostingEpoch lets stale epoch 1 claim and publish.
    let broken = Arc::new(SimOutboxStore::with_fence_mode(
        EpochFenceMode::BrokenIgnored,
    ));
    broken.set_epoch(origin.clone(), Some(epoch(1)));
    broken.insert_ready(intent.clone(), epoch(1));
    broken.advance_epoch_before_next_claim(origin.clone(), Some(epoch(2)));
    let broken_transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let broken_relay = OutboxRelay::standard(Arc::clone(&broken), Arc::clone(&broken_transport));
    let broken_report = broken_relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(10))
        .await
        .expect("broken store erroneously publishes stale epoch");
    assert_eq!(broken_report.fenced, 0);
    assert_eq!(broken_report.published, 1);
    assert_eq!(broken_transport.publish_calls(), 1);
    assert_eq!(
        broken
            .record(intent.token())
            .expect("mutated")
            .head()
            .progress(),
        OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
    );
}

#[tokio::test]
async fn confirm_publication_preserves_awaiting_ack_on_transient_errors_and_stale_caller_epoch() {
    let origin = origin_scope(b"order-confirm-guard");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(2)));
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    store.insert_ready(intent.clone(), epoch(2));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_millis(500))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let initial = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("enters awaiting ack");
    assert_eq!(initial.awaiting, 1);
    let stamp = store
        .record(intent.token())
        .expect("publishing record")
        .head()
        .stamp()
        .clone();

    // 1. Transient load_record error restores AwaitingAck.
    store.set_fault(StoreFault::FailNextLoadRecord);
    assert!(
        relay
            .confirm_publication(
                &stamp,
                PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
                epoch(2),
                OutboxTime::from_unix_millis(1_100),
            )
            .await
            .is_err()
    );

    // 2. Non-settling UnexpectedConfirmation restores AwaitingAck.
    let bad_confirm = relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::ExternalEffectConfirmed),
            epoch(2),
            OutboxTime::from_unix_millis(1_110),
        )
        .await
        .expect("unexpected confirmation conserved");
    assert!(matches!(
        bad_confirm.failures.as_slice(),
        [OutboxItemFailure::Refused {
            refusal: OutboxRefusal::UnexpectedConfirmation(
                PublicationConfirmation::ExternalEffectConfirmed
            ),
            ..
        }]
    ));

    // 3. Stale caller epoch(1) against live attempt epoch(2) does NOT delete live AwaitingAck.
    let stale_caller = relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(1),
            OutboxTime::from_unix_millis(1_120),
        )
        .await
        .expect("stale caller fenced");
    assert_eq!(stale_caller.fenced, 1);
    assert_eq!(stale_caller.fenced_by, Some(Some(epoch(2))));

    // 4. Contended and uncertain commit_progress restore AwaitingAck.
    store.set_fault(StoreFault::ContendNextProgress);
    let contended = relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(2),
            OutboxTime::from_unix_millis(1_130),
        )
        .await
        .expect("contended confirm");
    assert_eq!(contended.contended, 1);

    store.set_fault(StoreFault::FailNextProgress);
    let uncertain = relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(2),
            OutboxTime::from_unix_millis(1_140),
        )
        .await
        .expect("uncertain confirm");
    assert_eq!(uncertain.uncertain, 1);

    // Polling before ack_timeout proves AwaitingAck survived every transient/stale failure above.
    let still_waiting = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_499))
        .await
        .expect("still awaiting ack before deadline");
    assert_eq!(still_waiting.awaiting, 1);
    assert_eq!(still_waiting.retried, 0);
    assert_eq!(transport.publish_calls(), 1);
}

#[tokio::test]
async fn mid_batch_epoch_fenced_prunes_stale_awaiting_ack_and_stops_spawn_origin() {
    let origin = origin_scope(b"order-mid-fence");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_poll_interval(Duration::from_millis(10))
        .expect("non-zero poll interval")
        .with_ack_timeout(Duration::from_secs(60))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    // Token 0 enters AwaitingAck under epoch 1.
    let first = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("token 0 enters awaiting ack");
    assert_eq!(first.awaiting, 1);

    // Enqueue token 1 and advance authority to epoch 2 right before token 1 commits its claim.
    store.insert_ready(
        durable_intent(&origin, 1, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    store.advance_epoch_before_next_claim(origin.clone(), Some(epoch(2)));

    let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(1_050));
    let reads_before = store.read_count();
    let handle = relay.spawn_origin(origin.clone(), epoch(1), clock);
    store.wait_reads(reads_before + 1).await;
    tokio::task::yield_now().await;
    let shutdown = handle
        .close()
        .await
        .expect("worker stops on mid-batch fence");
    assert_eq!(
        shutdown.reason,
        OutboxShutdownReason::EpochFenced {
            observed: Some(epoch(2)),
        }
    );

    // Under epoch 2, token 0 is recovered immediately (no stale epoch 1 AwaitingAck leak).
    let recovered = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_060))
        .await
        .expect("epoch 2 recovers token 0 immediately");
    assert_eq!(recovered.retried, 1);
}

#[tokio::test]
async fn cursor_with_none_authority_fences_instead_of_pinning_cursor() {
    let origin = origin_scope(b"order-cursor-none");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    for ordinal in 0..3 {
        let intent = external_intent(&origin, ordinal, ExternalEffectContract::Reconciled);
        let head = OwnedOutboxHead::new(
            OwnedOutboxStamp::new(intent.token().clone(), epoch(1), 2),
            OutboxProgress::Reconciling,
        );
        store.insert_record(OutboxRecord::new(intent, head, 1).expect("valid reconciling"));
    }

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::ExternalEffectConfirmed,
    ));
    let config =
        OutboxRelayConfig::standard().with_batch_limit(NonZeroUsize::new(2).expect("non-zero"));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let page1 = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("page 1 succeeds");
    assert_eq!(page1.inspected, 2);
    assert_eq!(page1.awaiting, 2);

    let done2 = external_intent(&origin, 2, ExternalEffectContract::Reconciled);
    store.insert_record(
        OutboxRecord::new(
            done2.clone(),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(done2.token().clone(), epoch(1), 3),
                OutboxProgress::Published(PublicationConfirmation::ExternalEffectConfirmed),
            ),
            1,
        )
        .expect("valid published"),
    );
    store.set_epoch(origin.clone(), None);

    let fenced = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(110))
        .await
        .expect("fences when cursor active and authority None");
    assert_eq!(fenced.fenced, 1);
    assert_eq!(fenced.fenced_by, Some(None));

    store.set_epoch(origin.clone(), Some(epoch(1)));
    let resumed = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(120))
        .await
        .expect("resumed drain reads from start");
    assert_eq!(resumed.inspected, 2);
}

#[tokio::test]
async fn wrong_origin_record_from_store_is_refused_with_wrong_authority_scope() {
    let origin_a = origin_scope(b"order-a");
    let origin_b = origin_scope(b"order-b");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin_a.clone(), Some(epoch(1)));
    store.set_epoch(origin_b.clone(), Some(epoch(1)));
    let foreign = durable_intent(&origin_b, 0, PublicationAck::RecipientCommitted);
    let foreign_record = OutboxRecord::new(
        foreign.clone(),
        OwnedOutboxHead::ready(foreign.token().clone(), epoch(1)),
        0,
    )
    .expect("valid foreign ready record");
    store.insert_record(foreign_record.clone());
    store.inject_foreign_record_once(foreign_record);

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));

    let report = relay
        .drain_origin(&origin_a, epoch(1), OutboxTime::from_unix_millis(100))
        .await
        .expect("foreign record refused by Layer 2a");
    assert_eq!(transport.publish_calls(), 0);
    assert!(matches!(
        report.failures.as_slice(),
        [OutboxItemFailure::Refused {
            token,
            refusal: OutboxRefusal::WrongAuthorityScope,
        }] if token == foreign.token()
    ));
    assert_eq!(
        store
            .record(foreign.token())
            .expect("foreign untouched")
            .head()
            .progress(),
        OutboxProgress::Ready
    );
}

#[tokio::test]
async fn overlapping_drain_preserves_concurrently_inserted_awaiting_ack() {
    let origin = origin_scope(b"order-overlap-prune");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_secs(60))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let load_gate = PublishGate::manual();
    store.set_load_actionable_gate(Some(Arc::clone(&load_gate)));
    let relay_a = relay.clone();
    let origin_a = origin.clone();
    let task_a = tokio::spawn(async move {
        relay_a
            .drain_origin(&origin_a, epoch(1), OutboxTime::from_unix_millis(1_000))
            .await
    });
    load_gate.wait_arrivals(1).await;

    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    let report_b = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_005))
        .await
        .expect("call B inserts awaiting ack");
    assert_eq!(report_b.awaiting, 1);

    load_gate.release_all();
    let report_a = task_a
        .await
        .expect("task A joins")
        .expect("task A succeeds");
    assert_eq!(report_a.inspected, 0);

    let check = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_010))
        .await
        .expect("awaiting ack still protected");
    assert_eq!(check.awaiting, 1);
    assert_eq!(check.retried, 0);
}

#[tokio::test]
async fn panicking_publish_task_is_conserved_and_releases_active_guard_and_permit() {
    let origin = origin_scope(b"order-panic");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    store.insert_ready(
        durable_intent(&origin, 1, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    transport.push_publish_panic("simulated transport panic");
    let config =
        OutboxRelayConfig::standard().with_max_in_flight(NonZeroUsize::new(1).expect("non-zero"));
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let report = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("panicking task is conserved without aborting sibling");
    assert_eq!(report.published, 1);
    assert!(matches!(
        report.failures.as_slice(),
        [OutboxItemFailure::TaskPanicked { cause }] if cause.is_panic()
    ));

    let recovered = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_010))
        .await
        .expect("panicked token is immediately recoverable");
    assert_eq!(recovered.retried, 1);
}

#[tokio::test]
async fn spawn_origin_survives_store_read_error_and_tallies_store_read_errors() {
    let origin = origin_scope(b"order-read-err");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    store.set_fault(StoreFault::FailNextRead);

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::RecipientCommitted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_poll_interval(Duration::from_millis(5))
        .expect("non-zero poll interval");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);
    let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(1_000));

    let handle = relay.spawn_origin(origin, epoch(1), clock);
    store.wait_reads(2).await;
    let shutdown = handle.close().await.expect("worker closes cleanly");
    assert_eq!(shutdown.reason, OutboxShutdownReason::Closed);
    assert_eq!(shutdown.store_read_errors, 1);
    assert_eq!(shutdown.published, 1);
}

#[tokio::test]
async fn sub_millisecond_ack_timeout_rounds_up_to_one_millisecond() {
    let origin = origin_scope(b"order-subms");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_micros(500))
        .expect("sub-millisecond non-zero timeout allowed");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let initial = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("enters awaiting ack");
    assert_eq!(initial.awaiting, 1);

    let same_ms = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("same millisecond stays awaiting");
    assert_eq!(same_ms.awaiting, 1);
    assert_eq!(same_ms.retried, 0);

    let expired = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_001))
        .await
        .expect("next millisecond triggers recovery");
    assert_eq!(expired.retried, 1);
}

#[tokio::test]
async fn stale_epoch_fence_preserves_newer_epoch_awaiting_ack_on_shared_relay() {
    let origin = origin_scope(b"order-shared-epoch-fence");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(2)));
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    store.insert_ready(intent.clone(), epoch(2));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_secs(60))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    // Authoritative epoch 2 places token 0 into AwaitingAck.
    let initial = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("epoch 2 enters awaiting ack");
    assert_eq!(initial.awaiting, 1);

    // Overlapping stale epoch 1 pre-batch fence must NOT erase epoch 2's live AwaitingAck.
    let pre_fenced = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_050))
        .await
        .expect("stale epoch 1 pre-batch fenced");
    assert_eq!(pre_fenced.fenced, 1);
    assert_eq!(pre_fenced.fenced_by, Some(Some(epoch(2))));

    // Epoch 2 still sees token 0 protected in AwaitingAck before ack_timeout.
    let still_protected = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_100))
        .await
        .expect("epoch 2 awaiting ack survives stale fence");
    assert_eq!(still_protected.awaiting, 1);
    assert_eq!(still_protected.retried, 0);
    assert_eq!(transport.publish_calls(), 1);
}

#[tokio::test]
async fn confirm_publication_missing_and_mismatched_stamp_report_superseded() {
    let origin = origin_scope(b"order-confirm-superseded");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));

    // Missing record reports superseded == 1.
    let missing_stamp = OwnedOutboxStamp::new(token_for(&origin, 99), epoch(1), 1);
    let missing = relay
        .confirm_publication(
            &missing_stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(1),
            OutboxTime::from_unix_millis(100),
        )
        .await
        .expect("missing record returns superseded");
    assert_eq!(missing.superseded, 1);
    assert_eq!(missing.published, 0);

    // Mismatched revision reports superseded == 1 without mutating the record.
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    store.insert_ready(intent.clone(), epoch(1));
    let first = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(200))
        .await
        .expect("enters awaiting ack at revision 1");
    assert_eq!(first.awaiting, 1);

    let stale_stamp = OwnedOutboxStamp::new(intent.token().clone(), epoch(1), 99);
    let mismatched = relay
        .confirm_publication(
            &stale_stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            epoch(1),
            OutboxTime::from_unix_millis(210),
        )
        .await
        .expect("mismatched stamp returns superseded");
    assert_eq!(mismatched.superseded, 1);
    assert_eq!(mismatched.published, 0);
    assert_eq!(
        store
            .record(intent.token())
            .expect("record unchanged")
            .head()
            .progress(),
        OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt)
    );
}

#[tokio::test]
async fn overlapping_stale_snapshot_drain_preserves_same_token_awaiting_ack() {
    // 1. Cross-epoch overlapping drain on the same token T0:
    //    epoch 1 reads T0(Ready, rev 0), pauses; epoch 2 claims T0(Publishing, rev 1) -> AwaitingAck;
    //    epoch 1 resumes and must NOT overwrite/delete epoch 2's live AwaitingAck.
    let origin = origin_scope(b"order-overlap-same-token-cross-epoch");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    store.insert_ready(intent.clone(), epoch(1));

    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let config = OutboxRelayConfig::standard()
        .with_ack_timeout(Duration::from_secs(60))
        .expect("non-zero ack timeout");
    let relay = OutboxRelay::new(Arc::clone(&store), Arc::clone(&transport), config);

    let cross_gate = PublishGate::manual();
    store.set_load_actionable_gate(Some(Arc::clone(&cross_gate)));
    let stale_relay = relay.clone();
    let stale_origin = origin.clone();
    let stale_task = tokio::spawn(async move {
        stale_relay
            .drain_origin(&stale_origin, epoch(1), OutboxTime::from_unix_millis(1_000))
            .await
    });
    cross_gate.wait_arrivals(1).await;

    store.set_epoch(origin.clone(), Some(epoch(2)));
    let live_report = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_005))
        .await
        .expect("epoch 2 claims T0 into AwaitingAck");
    assert_eq!(live_report.awaiting, 1);

    cross_gate.release_all();
    let stale_report = stale_task
        .await
        .expect("stale task joins")
        .expect("stale task returns cleanly");
    assert_eq!(stale_report.inspected, 1);
    assert_eq!(stale_report.published, 0);

    let verify_cross = relay
        .drain_origin(&origin, epoch(2), OutboxTime::from_unix_millis(1_100))
        .await
        .expect("epoch 2 AwaitingAck survives delayed epoch 1 snapshot");
    assert_eq!(verify_cross.awaiting, 1);
    assert_eq!(verify_cross.retried, 0);

    // 2. Same-epoch overlapping drain on the same token T0 (rev 0 snapshot vs live rev 1 AwaitingAck):
    let origin_same = origin_scope(b"order-overlap-same-token-same-epoch");
    store.set_epoch(origin_same.clone(), Some(epoch(1)));
    store.insert_ready(
        durable_intent(&origin_same, 0, PublicationAck::RecipientCommitted),
        epoch(1),
    );
    let same_gate = PublishGate::manual();
    store.set_load_actionable_gate(Some(Arc::clone(&same_gate)));
    let delayed_relay = relay.clone();
    let delayed_origin = origin_same.clone();
    let delayed_task = tokio::spawn(async move {
        delayed_relay
            .drain_origin(
                &delayed_origin,
                epoch(1),
                OutboxTime::from_unix_millis(2_000),
            )
            .await
    });
    same_gate.wait_arrivals(1).await;

    let winner = relay
        .drain_origin(&origin_same, epoch(1), OutboxTime::from_unix_millis(2_005))
        .await
        .expect("winner claims T0 into AwaitingAck at rev 1");
    assert_eq!(winner.awaiting, 1);

    same_gate.release_all();
    let delayed = delayed_task
        .await
        .expect("delayed task joins")
        .expect("delayed task skips superseded snapshot");
    assert_eq!(delayed.inspected, 1);
    assert_eq!(delayed.published, 0);

    let verify_same = relay
        .drain_origin(&origin_same, epoch(1), OutboxTime::from_unix_millis(2_100))
        .await
        .expect("same-epoch rev 1 AwaitingAck survives delayed rev 0 snapshot");
    assert_eq!(verify_same.awaiting, 1);
    assert_eq!(verify_same.retried, 0);
}

#[tokio::test]
async fn defect_inversion_premature_published_on_transport_accepted_violates_out04() {
    let origin = origin_scope(b"order-invert-ack");
    let store = Arc::new(SimOutboxStore::new());
    store.set_epoch(origin.clone(), Some(epoch(1)));
    let intent = durable_intent(&origin, 0, PublicationAck::RecipientCommitted);
    store.insert_ready(intent.clone(), epoch(1));

    // Attempting to construct a prematurely Published(TransportAccepted) record fails validation.
    let premature = OutboxRecord::new(
        intent.clone(),
        OwnedOutboxHead::new(
            OwnedOutboxStamp::new(intent.token().clone(), epoch(1), 2),
            OutboxProgress::Published(PublicationConfirmation::TransportAccepted),
        ),
        1,
    );
    assert_eq!(
        premature,
        Err(OutboxRefusal::InvalidProgress {
            progress: OutboxProgress::Published(PublicationConfirmation::TransportAccepted),
        })
    );

    // The relay under TransportAccepted never marks a RecipientCommitted route Published.
    let transport = Arc::new(SimOutboxTransport::confirming(
        PublicationConfirmation::TransportAccepted,
    ));
    let relay = OutboxRelay::standard(Arc::clone(&store), Arc::clone(&transport));
    let report = relay
        .drain_origin(&origin, epoch(1), OutboxTime::from_unix_millis(1_000))
        .await
        .expect("drain succeeds");
    assert_eq!(report.published, 0);
    assert_eq!(report.awaiting, 1);
    assert_eq!(
        store
            .record(intent.token())
            .expect("still publishing")
            .head()
            .progress(),
        OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt)
    );
}

// --- Deterministic ClusterSimulator 2-host outbox bridge (origin + recipient) ---

const ORIGIN_HOST: HostId = HostId::new(0);
const RECIPIENT_HOST: HostId = HostId::new(1);

#[derive(Clone, Debug)]
struct SharedOutboxLedger {
    authority: HostingEpoch,
    records: BTreeMap<OwnedDeliveryToken, OutboxRecord>,
    recipient_applied: BTreeMap<OwnedDeliveryToken, usize>,
}

#[derive(Clone)]
struct SimOutboxHostConfig {
    role: SimRole,
    origin: OwnedStreamScope,
    ledger: Arc<Mutex<SharedOutboxLedger>>,
    max_in_flight: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SimRole {
    Origin,
    Recipient,
}

#[derive(Debug)]
enum SimLocalInput {
    SetPeer(Endpoint),
    SetEpoch(HostingEpoch),
    Drain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SimHandoffStatus {
    Enqueued,
    Uncertain,
}

#[derive(Debug)]
enum SimObservation {
    Dispatched {
        token: OwnedDeliveryToken,
        revision: u64,
        handoff: SimHandoffStatus,
    },
    Settled {
        token: OwnedDeliveryToken,
        progress: OutboxProgress,
    },
    Fenced {
        observed: HostingEpoch,
    },
    RecipientApplied {
        token: OwnedDeliveryToken,
        total_applications: usize,
    },
}

#[derive(Debug)]
struct SimStartupError;

struct SimOutboxNode {
    config: SimOutboxHostConfig,
    peer: Option<Endpoint>,
    local_epoch: HostingEpoch,
    in_flight: BTreeSet<OwnedDeliveryToken>,
    now_ms: u64,
}

impl SimOutboxNode {
    fn encode_delivery(ordinal: u32, epoch_val: u64, revision: u64) -> Datagram {
        let mut bytes = Vec::with_capacity(21);
        bytes.push(1);
        bytes.extend_from_slice(&ordinal.to_be_bytes());
        bytes.extend_from_slice(&epoch_val.to_be_bytes());
        bytes.extend_from_slice(&revision.to_be_bytes());
        Datagram::new(Arc::from(bytes), Arc::from(&b"delivery"[..]))
    }

    fn encode_ack(ordinal: u32, epoch_val: u64, revision: u64) -> Datagram {
        let mut bytes = Vec::with_capacity(21);
        bytes.push(2);
        bytes.extend_from_slice(&ordinal.to_be_bytes());
        bytes.extend_from_slice(&epoch_val.to_be_bytes());
        bytes.extend_from_slice(&revision.to_be_bytes());
        Datagram::new(Arc::from(bytes), Arc::from(&b"ack"[..]))
    }

    fn decode_frame(datagram: &Datagram) -> Option<(u8, u32, u64, u64)> {
        let bytes = datagram.protected();
        if bytes.len() != 21 {
            return None;
        }
        let kind = bytes[0];
        let ordinal = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
        let epoch_val = u64::from_be_bytes([
            bytes[5], bytes[6], bytes[7], bytes[8], bytes[9], bytes[10], bytes[11], bytes[12],
        ]);
        let revision = u64::from_be_bytes([
            bytes[13], bytes[14], bytes[15], bytes[16], bytes[17], bytes[18], bytes[19], bytes[20],
        ]);
        Some((kind, ordinal, epoch_val, revision))
    }

    fn drain_origin_sync(&mut self, step: &mut HostStep<'_, SimObservation>) {
        let Some(peer) = self.peer.clone() else {
            return;
        };
        let now = OutboxTime::from_unix_millis(self.now_ms);
        let (authority_epoch, snapshot): (HostingEpoch, Vec<OutboxRecord>) = {
            let ledger = self.config.ledger.lock();
            (ledger.authority, ledger.records.values().cloned().collect())
        };
        if authority_epoch != self.local_epoch {
            step.observe(SimObservation::Fenced {
                observed: authority_epoch,
            });
            return;
        }

        for record in snapshot {
            if self.in_flight.len() >= self.config.max_in_flight {
                break;
            }
            let token = record.intent().token().clone();
            if self.in_flight.contains(&token) {
                continue;
            }
            let intent_view = record.intent().as_intent();
            let head_view = record.head().as_head();
            let machine = OutboxRelayMachine::new(&intent_view, self.local_epoch);
            let auth = OutboxAuthority::new(self.config.origin.as_scope(), Some(authority_epoch));

            match record.head().progress() {
                OutboxProgress::Ready | OutboxProgress::RetryAt { .. } => {
                    if let Ok(OutboxDecision::Claim(claim)) =
                        machine.decide(auth, &head_view, OutboxEvent::Claim { now })
                    {
                        let write = OutboxClaimWrite::from_claim(claim, record.attempts());
                        let applied = {
                            let mut ledger = self.config.ledger.lock();
                            if write
                                .check(&self.config.origin, Some(ledger.authority), record.head())
                                .is_ok()
                            {
                                let next = OutboxRecord::new(
                                    record.intent().clone(),
                                    write.next_head(),
                                    write.next_attempts(),
                                )
                                .expect("valid claimed record");
                                ledger.records.insert(token.clone(), next);
                                true
                            } else {
                                false
                            }
                        };
                        if applied {
                            self.in_flight.insert(token.clone());
                            let datagram = Self::encode_delivery(
                                token.ordinal(),
                                write.next_epoch().get().get(),
                                write.next_revision(),
                            );
                            let handoff =
                                if matches!(step.try_send(&peer, datagram), Handoff::Enqueued) {
                                    SimHandoffStatus::Enqueued
                                } else {
                                    SimHandoffStatus::Uncertain
                                };
                            step.observe(SimObservation::Dispatched {
                                token,
                                revision: write.next_revision(),
                                handoff,
                            });
                        }
                    }
                }
                OutboxProgress::Publishing(_) => {
                    self.recover_publishing_sync(authority_epoch, &record, now, step);
                }
                _ => {}
            }
        }
    }

    fn recover_publishing_sync(
        &self,
        authority_epoch: HostingEpoch,
        record: &OutboxRecord,
        now: OutboxTime,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        let token = record.intent().token().clone();
        let intent_view = record.intent().as_intent();
        let head_view = record.head().as_head();
        let machine = OutboxRelayMachine::new(&intent_view, self.local_epoch);
        let auth = OutboxAuthority::new(self.config.origin.as_scope(), Some(authority_epoch));
        if let Ok(OutboxDecision::Write(update)) = machine.decide(
            auth,
            &head_view,
            OutboxEvent::Recover {
                attempt: *head_view.stamp(),
                disposition: UncertainPublication::RetryAt(now),
            },
        ) {
            let write = OutboxProgressWrite::from_update(update, record.attempts());
            let mut ledger = self.config.ledger.lock();
            if write
                .check(&self.config.origin, Some(ledger.authority), record.head())
                .is_ok()
            {
                let next =
                    OutboxRecord::new(record.intent().clone(), write.next_head(), write.attempts())
                        .expect("valid recovered record");
                ledger.records.insert(token.clone(), next);
                step.observe(SimObservation::Settled {
                    token,
                    progress: write.next_progress(),
                });
            }
        }
    }

    fn receive_packet(
        &mut self,
        from: &Endpoint,
        datagram: &Datagram,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        let Some((kind, ordinal, epoch_val, revision)) = Self::decode_frame(datagram) else {
            return;
        };
        let token = token_for(&self.config.origin, ordinal);
        match (self.config.role, kind) {
            (SimRole::Recipient, 1) => {
                // Transactional recipient deduplication keyed by OwnedDeliveryToken.
                let total = {
                    let mut ledger = self.config.ledger.lock();
                    let entry = ledger.recipient_applied.entry(token.clone()).or_insert(0);
                    if *entry == 0 {
                        *entry = 1;
                    }
                    *entry
                };
                step.observe(SimObservation::RecipientApplied {
                    token,
                    total_applications: total,
                });
                let _handoff = step.try_send(from, Self::encode_ack(ordinal, epoch_val, revision));
            }
            (SimRole::Origin, 2) => {
                let Some(record) = ({
                    let ledger = self.config.ledger.lock();
                    ledger.records.get(&token).cloned()
                }) else {
                    return;
                };
                let authority_epoch = {
                    let ledger = self.config.ledger.lock();
                    ledger.authority
                };
                let attempt_stamp =
                    OwnedOutboxStamp::new(token.clone(), epoch(epoch_val), revision);
                let intent_view = record.intent().as_intent();
                let head_view = record.head().as_head();
                let machine = OutboxRelayMachine::new(&intent_view, self.local_epoch);
                let auth =
                    OutboxAuthority::new(self.config.origin.as_scope(), Some(authority_epoch));
                let event = OutboxEvent::Publication {
                    attempt: attempt_stamp.as_stamp(),
                    observation: PublicationObservation::Confirmed(
                        PublicationConfirmation::RecipientCommitted,
                    ),
                };
                if let Ok(OutboxDecision::Write(update)) = machine.decide(auth, &head_view, event) {
                    let write = OutboxProgressWrite::from_update(update, record.attempts());
                    let mut ledger = self.config.ledger.lock();
                    if write
                        .check(&self.config.origin, Some(ledger.authority), record.head())
                        .is_ok()
                    {
                        let next = OutboxRecord::new(
                            record.intent().clone(),
                            write.next_head(),
                            write.attempts(),
                        )
                        .expect("valid confirmed record");
                        ledger.records.insert(token.clone(), next);
                        self.in_flight.remove(&token);
                        step.observe(SimObservation::Settled {
                            token,
                            progress: write.next_progress(),
                        });
                    }
                }
            }
            _ => {}
        }
    }
}

impl SimHost for SimOutboxNode {
    type Config = SimOutboxHostConfig;
    type Input = SimLocalInput;
    type Observation = SimObservation;
    type StartupError = SimStartupError;

    fn boot(
        config: &Self::Config,
        _endpoint: &Endpoint,
        now: Duration,
    ) -> Result<Self, Self::StartupError> {
        let authority = {
            let ledger = config.ledger.lock();
            ledger.authority
        };
        Ok(Self {
            config: config.clone(),
            peer: None,
            local_epoch: authority,
            in_flight: BTreeSet::new(),
            now_ms: u64::try_from(now.as_millis()).unwrap_or(u64::MAX),
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        match input {
            HostInput::Local(SimLocalInput::SetPeer(endpoint)) => {
                self.peer = Some(endpoint);
            }
            HostInput::Local(SimLocalInput::SetEpoch(new_epoch)) => {
                self.local_epoch = new_epoch;
            }
            HostInput::Local(SimLocalInput::Drain) => {
                self.drain_origin_sync(step);
            }
            HostInput::Packet { from, datagram } => {
                self.receive_packet(&from, &datagram, step);
            }
            HostInput::Tick(now) => {
                self.now_ms = u64::try_from(now.as_millis()).unwrap_or(u64::MAX);
            }
        }
    }
}

fn start_sim_host(sim: &mut ClusterSimulator<SimOutboxNode>, host: HostId) -> Endpoint {
    let events = sim
        .advance(ScenarioInput::Start(host))
        .expect("start host succeeds");
    let [ScenarioEvent::Started { endpoint, .. }] = events.as_slice() else {
        panic!("expected Started event, got {events:?}");
    };
    endpoint.clone()
}

fn first_enqueued_packet(events: &[ScenarioEvent<SimObservation>]) -> PacketId {
    events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("expected enqueued packet")
}

fn build_sim_cluster(
    origin: &OwnedStreamScope,
) -> (
    ClusterSimulator<SimOutboxNode>,
    Arc<Mutex<SharedOutboxLedger>>,
    Endpoint,
    Endpoint,
) {
    let mut initial_records = BTreeMap::new();
    for ordinal in 0..3 {
        let intent = durable_intent(origin, ordinal, PublicationAck::RecipientCommitted);
        let head = OwnedOutboxHead::ready(intent.token().clone(), epoch(1));
        initial_records.insert(
            intent.token().clone(),
            OutboxRecord::new(intent, head, 0).expect("valid ready"),
        );
    }
    let ledger = Arc::new(Mutex::new(SharedOutboxLedger {
        authority: epoch(1),
        records: initial_records,
        recipient_applied: BTreeMap::new(),
    }));
    let mut sim = ClusterSimulator::new(
        vec![
            SimOutboxHostConfig {
                role: SimRole::Origin,
                origin: origin.clone(),
                ledger: Arc::clone(&ledger),
                max_in_flight: 2,
            },
            SimOutboxHostConfig {
                role: SimRole::Recipient,
                origin: origin.clone(),
                ledger: Arc::clone(&ledger),
                max_in_flight: 2,
            },
        ],
        NonZeroUsize::new(16).expect("non-zero capacity"),
    )
    .expect("cluster builds");
    let origin_ep = start_sim_host(&mut sim, ORIGIN_HOST);
    let recipient_ep = start_sim_host(&mut sim, RECIPIENT_HOST);
    let _ = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::SetPeer(recipient_ep.clone()),
        })
        .expect("set peer");
    (sim, ledger, origin_ep, recipient_ep)
}

fn deliver_with_duplicate_and_verify_ack(
    sim: &mut ClusterSimulator<SimOutboxNode>,
    origin: &OwnedStreamScope,
    packet: PacketId,
) -> PacketId {
    let dup_events = sim
        .advance(ScenarioInput::Packet {
            id: packet,
            action: PacketAction::Duplicate,
        })
        .expect("duplicate packet 0");
    let [ScenarioEvent::Duplicated { copy, .. }] = dup_events.as_slice() else {
        panic!("expected duplicated packet");
    };
    let ack_events = sim
        .advance(ScenarioInput::Packet {
            id: packet,
            action: PacketAction::Deliver,
        })
        .expect("deliver original packet 0");
    assert!(ack_events.iter().any(|event| matches!(
        event,
        ScenarioEvent::Observed {
            observation: SimObservation::RecipientApplied {
                token,
                total_applications: 1,
            },
            ..
        } if *token == token_for(origin, 0)
    )));
    let ack_packet = first_enqueued_packet(&ack_events);
    let dup_delivery = sim
        .advance(ScenarioInput::Packet {
            id: *copy,
            action: PacketAction::Deliver,
        })
        .expect("deliver duplicate packet 0");
    assert!(dup_delivery.iter().any(|event| matches!(
        event,
        ScenarioEvent::Observed {
            observation: SimObservation::RecipientApplied {
                token,
                total_applications: 1,
            },
            ..
        } if *token == token_for(origin, 0)
    )));
    ack_packet
}

fn crash_and_failover_origin(
    sim: &mut ClusterSimulator<SimOutboxNode>,
    ledger: &Arc<Mutex<SharedOutboxLedger>>,
    old_origin_ep: &Endpoint,
    recipient_ep: Endpoint,
) {
    let _ = sim
        .advance(ScenarioInput::Crash(ORIGIN_HOST))
        .expect("crash origin");
    {
        let mut shared = ledger.lock();
        shared.authority = epoch(2);
    }
    let _ = sim
        .advance(ScenarioInput::SetLink {
            from: ORIGIN_HOST,
            to: RECIPIENT_HOST,
            state: LinkState::Connected,
        })
        .expect("heal link");
    let new_origin_ep = start_sim_host(sim, ORIGIN_HOST);
    assert_ne!(new_origin_ep.session(), old_origin_ep.session());
    let _ = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::SetPeer(recipient_ep),
        })
        .expect("rebind peer");
}

fn verify_fenced_and_complete_under_epoch_2(
    sim: &mut ClusterSimulator<SimOutboxNode>,
    ledger: &Arc<Mutex<SharedOutboxLedger>>,
    origin: &OwnedStreamScope,
) {
    let _ = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::SetEpoch(epoch(1)),
        })
        .expect("set stale epoch");
    let fenced_events = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::Drain,
        })
        .expect("stale epoch drain");
    assert!(matches!(
        fenced_events.as_slice(),
        [ScenarioEvent::Observed {
            observation: SimObservation::Fenced { observed },
            ..
        }] if *observed == epoch(2)
    ));

    let _ = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::SetEpoch(epoch(2)),
        })
        .expect("set authoritative epoch 2");
    let _ = sim
        .advance(ScenarioInput::AdvanceMonotonic(Duration::from_secs(1)))
        .expect("advance monotonic clock");

    for _ in 0..4 {
        let _ = sim
            .advance(ScenarioInput::Local {
                host: ORIGIN_HOST,
                input: SimLocalInput::Drain,
            })
            .expect("drain under epoch 2");
        let pending: Vec<PacketId> = sim.pending().collect();
        for id in pending {
            let _ = sim
                .advance(ScenarioInput::Packet {
                    id,
                    action: PacketAction::Deliver,
                })
                .expect("deliver pending sim packet");
        }
    }

    let final_ledger = ledger.lock();
    for ordinal in 0..3 {
        let token = token_for(origin, ordinal);
        assert_eq!(
            final_ledger
                .records
                .get(&token)
                .expect("record present")
                .head()
                .progress(),
            OutboxProgress::Published(PublicationConfirmation::RecipientCommitted)
        );
        assert_eq!(final_ledger.recipient_applied.get(&token).copied(), Some(1));
    }
}

#[test]
fn cluster_simulator_outbox_crash_duplication_partition_and_epoch_transfer() {
    let origin = origin_scope(b"sim-order-1");
    let (mut sim, ledger, origin_ep, recipient_ep) = build_sim_cluster(&origin);

    let _ = sim
        .advance(ScenarioInput::LoseNextReceipt {
            from: ORIGIN_HOST,
            to: RECIPIENT_HOST,
        })
        .expect("lose next receipt");

    let drain_events = sim
        .advance(ScenarioInput::Local {
            host: ORIGIN_HOST,
            input: SimLocalInput::Drain,
        })
        .expect("drain dispatches bounded batch");
    let enqueued_packets: Vec<PacketId> = drain_events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .collect();
    assert_eq!(enqueued_packets.len(), 2);
    assert!(drain_events.iter().any(|event| matches!(
        event,
        ScenarioEvent::Observed {
            observation: SimObservation::Dispatched {
                token,
                revision: 1,
                handoff: SimHandoffStatus::Uncertain,
            },
            ..
        } if *token == token_for(&origin, 0)
    )));

    let ack0_packet = deliver_with_duplicate_and_verify_ack(&mut sim, &origin, enqueued_packets[0]);

    let _ = sim
        .advance(ScenarioInput::SetLink {
            from: ORIGIN_HOST,
            to: RECIPIENT_HOST,
            state: LinkState::Partitioned,
        })
        .expect("partition link");
    let _ = sim
        .advance(ScenarioInput::Packet {
            id: enqueued_packets[1],
            action: PacketAction::Deliver,
        })
        .expect("partition drops packet 1");

    let settled0 = sim
        .advance(ScenarioInput::Packet {
            id: ack0_packet,
            action: PacketAction::Deliver,
        })
        .expect("deliver ack for token 0");
    assert!(settled0.iter().any(|event| matches!(
        event,
        ScenarioEvent::Observed {
            observation: SimObservation::Settled {
                token,
                progress: OutboxProgress::Published(PublicationConfirmation::RecipientCommitted),
            },
            ..
        } if *token == token_for(&origin, 0)
    )));

    crash_and_failover_origin(&mut sim, &ledger, &origin_ep, recipient_ep);
    verify_fenced_and_complete_under_epoch_2(&mut sim, &ledger, &origin);
}
