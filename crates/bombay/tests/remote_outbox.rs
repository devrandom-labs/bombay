//! Layer 4 end-to-end mTLS outbox delivery, two-process crash/reconnect (`C-05`),
//! bounded `Semaphore` backlog draining (`OUT-02`), crash-safe checkpointing (`OUT-04`),
//! single-apply recipient deduplication (`OUT-05`), true `Network::router` outage/reconnect,
//! and Law 2 defect-inversion integration tests (`#868`).
#![cfg(all(feature = "remote", feature = "durable"))]

mod network_support;

use core::convert::Infallible;
use core::future::{Future, pending, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

use bombay::durable::{Decision, Handled, Hosted, Namespace, OutboxDelivery};
use bombay::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AuthorityTime, CompatibilityRequirement, DeploymentId, DiscoveryEpoch,
    ForwardingSupport, NodeAdvertisement, NodeAdvertisementInput, NodeAid, ProtocolName,
    RouteCache, RouteCacheConfig, RouteResolution, RouteTime, RouteUpdateOutcome, RuntimeSessionId,
    TenantId,
};
use bombay::ports::outbox::{
    CommandGeneration, CommandId, FixedOutboxClock, HostingEpoch, OutboxAuthority, OutboxClock,
    OutboxDecision, OutboxDraft, OutboxEvent, OutboxIntent, OutboxPort, OutboxProgress,
    OutboxQuarantine, OutboxRelay, OutboxRelayConfig, OutboxRelayMachine, OutboxRetryPolicy,
    OutboxRoute, OutboxStamp, OutboxTime, OwnedDeliveryToken, OwnedOutboxRoute, OwnedStreamScope,
    PoisonDisposition, PriorPublication, PublicationAck, PublicationObservation,
    PublicationRefusal, TerminalPoisonDisposition,
};
use bombay::prelude::*;
use bombay::remote::{
    InboundOutboxDelivery, Network, OutboxDeliveryOutcome, OutboxPeerResolver, OutboxResponder,
    ResolvedOutboxPeer, outbox_protocol_name,
};
use bombay::testing::SimulatedMeshIdentity;
use bombay_durable_drivers::fjall::FjallStore;
use bombay_durable_drivers::memory::InMemoryStore;
use bombay_durable_drivers::tempdir;
use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{RawEventStore, Store};
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout};

const SENDER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const RECIPIENT_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER_AID: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x8681;
const TEST_BOUND: Duration = Duration::from_secs(45);
const TRANSPORT_TIMEOUT: Duration = Duration::from_millis(800);

const ENV_CHILD_ROLE: &str = "BOMBAY_OUTBOX_CHILD_ROLE";
const ENV_CHILD_MODE: &str = "BOMBAY_OUTBOX_CHILD_MODE";
const ENV_CHILD_ADDR: &str = "BOMBAY_OUTBOX_CHILD_ADDR";
const ENV_CHILD_STORE: &str = "BOMBAY_OUTBOX_CHILD_STORE";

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
struct Debit(u64);

impl Handle<Credit> for OriginAccount {
    fn handle(
        _state: &AccountState,
        command: Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(command.0))))
    }
}

impl Handle<Credit> for RecipientAccount {
    fn handle(
        _state: &AccountState,
        command: Credit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        Ok(Some(Events::new(LedgerEvent::Credited(command.0))))
    }
}

impl Handle<Debit> for RecipientAccount {
    fn handle(
        state: &AccountState,
        command: Debit,
    ) -> Result<Option<Events<LedgerEvent>>, InsufficientBalance> {
        if state.balance < command.0 {
            return Err(InsufficientBalance {
                balance: state.balance,
                requested: command.0,
            });
        }
        Ok(Some(Events::new(LedgerEvent::Debited(command.0))))
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment(name: &str) -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from(name)).expect("valid deployment")
}

fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol")
}

fn namespace(dep: &str, family: &str, controller: NodeAid) -> Namespace {
    Namespace::new(
        deployment(dep),
        TenantId::default(),
        protocol_name(family),
        controller.into(),
    )
}

#[derive(Clone)]
struct SinglePeerResolver {
    target: NodeAid,
}

impl OutboxPeerResolver for SinglePeerResolver {
    type Error = Infallible;

    fn resolve(
        &self,
        _recipient: &OwnedStreamScope,
    ) -> impl Future<Output = Result<ResolvedOutboxPeer, Self::Error>> + Send {
        ready(Ok(ResolvedOutboxPeer::new(self.target.clone())))
    }
}

struct DurableRecipientResponder<Backend: PolicyInbox + 'static> {
    entity: bombay::durable::EntityRef<RecipientAccount, Backend>,
}

impl<Backend: PolicyInbox + 'static> OutboxResponder for DurableRecipientResponder<Backend> {
    async fn deliver(&self, delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        let Ok(bytes) = <[u8; 8]>::try_from(delivery.payload()) else {
            return OutboxDeliveryOutcome::Rejected;
        };
        let amount = u64::from_be_bytes(bytes);
        let wire_delivery = OutboxDelivery {
            token: delivery.token(),
            payload: delivery.payload(),
        };
        let outcome = if amount == 0 {
            self.entity
                .deliver_outbox(wire_delivery, Debit(10_000))
                .await
        } else {
            self.entity
                .deliver_outbox(wire_delivery, Credit(amount))
                .await
        };
        match outcome {
            Ok(Handled::Decided(Decision::Changed(_) | Decision::NoOp(_))) => {
                OutboxDeliveryOutcome::Committed
            }
            Ok(Handled::Recorded(_)) => OutboxDeliveryOutcome::Recorded,
            Ok(Handled::Decided(Decision::Rejected(_))) => OutboxDeliveryOutcome::Rejected,
            Err(_) => OutboxDeliveryOutcome::Uncertain,
        }
    }
}

struct ScriptedResponder {
    outcome: OutboxDeliveryOutcome,
    calls: Arc<AtomicUsize>,
    stall_first: AtomicBool,
    release_stall: Option<Arc<Notify>>,
}

impl OutboxResponder for ScriptedResponder {
    async fn deliver(&self, _delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        self.calls.fetch_add(1, Ordering::AcqRel);
        if self.stall_first.swap(false, Ordering::AcqRel)
            && let Some(release) = &self.release_stall
        {
            release.notified().await;
            return OutboxDeliveryOutcome::Uncertain;
        }
        self.outcome
    }
}

/// Ensures any spawned OS child is killed and reaped on every normal or panic exit.
struct ChildReaper {
    child: Option<Child>,
}

impl ChildReaper {
    fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    fn kill_and_wait(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _killed = child.kill();
            let _status = child.wait();
        }
    }

    fn wait_success(&mut self) {
        if let Some(mut child) = self.child.take() {
            let status = child.wait().expect("wait child exit");
            assert!(status.success(), "child exited unsuccessfully: {status}");
        }
    }
}

impl Drop for ChildReaper {
    fn drop(&mut self) {
        self.kill_and_wait();
    }
}

struct InFlightGuard {
    counter: Arc<AtomicUsize>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One-shot 3-arrival concurrency barrier that opens permanently once `peak == 3` is observed
/// so the final wave (`13 % 3 == 1`) drains without deadlocking.
struct BarrierThreeResponder<Backend: PolicyInbox + 'static> {
    entity: bombay::durable::EntityRef<RecipientAccount, Backend>,
    in_flight: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    recorded: Arc<AtomicUsize>,
    opened: Arc<AtomicBool>,
    barrier: Arc<Notify>,
}

impl<Backend: PolicyInbox + 'static> OutboxResponder for BarrierThreeResponder<Backend> {
    async fn deliver(&self, delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        let current = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
        let _guard = InFlightGuard {
            counter: Arc::clone(&self.in_flight),
        };
        self.peak.fetch_max(current, Ordering::AcqRel);

        if !self.opened.load(Ordering::Acquire) {
            if current >= 3 {
                self.opened.store(true, Ordering::Release);
                self.barrier.notify_waiters();
            } else {
                let wait_deadline = Instant::now() + Duration::from_secs(15);
                while !self.opened.load(Ordering::Acquire) {
                    let notified = self.barrier.notified();
                    if self.opened.load(Ordering::Acquire) {
                        break;
                    }
                    let remaining = wait_deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    drop(timeout(remaining, notified).await);
                }
            }
        }

        let Ok(bytes) = <[u8; 8]>::try_from(delivery.payload()) else {
            return OutboxDeliveryOutcome::Rejected;
        };
        let amount = u64::from_be_bytes(bytes);
        let wire_delivery = OutboxDelivery {
            token: delivery.token(),
            payload: delivery.payload(),
        };
        match self
            .entity
            .deliver_outbox(wire_delivery, Credit(amount))
            .await
        {
            Ok(Handled::Decided(Decision::Changed(_) | Decision::NoOp(_))) => {
                OutboxDeliveryOutcome::Committed
            }
            Ok(Handled::Recorded(_)) => {
                self.recorded.fetch_add(1, Ordering::AcqRel);
                OutboxDeliveryOutcome::Recorded
            }
            Ok(Handled::Decided(Decision::Rejected(_))) => OutboxDeliveryOutcome::Rejected,
            Err(_) => OutboxDeliveryOutcome::Uncertain,
        }
    }
}

struct CommitThenStallResponder<Backend: PolicyInbox + 'static> {
    entity: bombay::durable::EntityRef<RecipientAccount, Backend>,
}

fn emit_stdout_line(line: &str) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}").expect("write marker");
    stdout.flush().expect("flush marker");
}

impl<Backend: PolicyInbox + 'static> OutboxResponder for CommitThenStallResponder<Backend> {
    async fn deliver(&self, delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        let bytes = <[u8; 8]>::try_from(delivery.payload()).expect("8-byte amount payload");
        let amount = u64::from_be_bytes(bytes);
        let wire_delivery = OutboxDelivery {
            token: delivery.token(),
            payload: delivery.payload(),
        };
        let handled = self
            .entity
            .deliver_outbox(wire_delivery, Credit(amount))
            .await
            .expect("commit before kill");
        assert!(matches!(handled, Handled::Decided(Decision::Changed(_))));
        emit_stdout_line("COMMITTED_BEFORE_KILL");
        pending::<OutboxDeliveryOutcome>().await
    }
}

async fn read_marker_async(
    mut reader: BufReader<std::process::ChildStdout>,
    prefix: &'static str,
) -> (BufReader<std::process::ChildStdout>, String) {
    spawn_blocking(move || {
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader.read_line(&mut line).expect("read child stdout line");
            assert!(
                read > 0,
                "child closed stdout before emitting expected marker `{prefix}`"
            );
            let trimmed = line.trim();
            if trimmed.starts_with(prefix) {
                return (reader, trimmed.to_owned());
            }
        }
    })
    .await
    .expect("join stdout reader")
}

// =============================================================================
// Separate OS Child Entrypoint for Test 2 (`C-05` Two-Process Crash/Reconnect)
// =============================================================================

#[ignore = "spawned explicitly by two_node_os_mtls_crash_reconnect_outbox_drain_and_dedup"]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbox_recipient_child_worker() {
    if std::env::var(ENV_CHILD_ROLE).ok().as_deref() != Some("recipient") {
        return;
    }
    let mode = std::env::var(ENV_CHILD_MODE).expect("child mode env");
    let addr = std::env::var(ENV_CHILD_ADDR).expect("child listen addr env");
    let store_path = std::env::var(ENV_CHILD_STORE).expect("child store path env");

    let dep = "outbox-two-proc";
    let recipient_aid = aid(RECIPIENT_AID);
    let recipient_ns = namespace(dep, "recipient", recipient_aid.clone());
    let network = Network::peer(
        Some(endpoints(&Holder::Recipient, vec![addr])),
        None,
        deployment_roots(),
    );
    let identity = SimulatedMeshIdentity::new(recipient_aid, deployment(dep), network, SECRET)
        .with_discovery_epoch(DiscoveryEpoch::Volatile);

    let store = FjallStore::builder(Path::new(&store_path))
        .open()
        .expect("child open fjall store")
        .into_store();
    let app = App::new()
        .store(store)
        .test_identity(identity)
        .actor(RecipientAccount.namespace(recipient_ns))
        .start()
        .await
        .expect("child start recipient app");
    let entity = app.entity::<RecipientAccount, _>("acct-1".to_owned());
    // Warm up Fjall stream handle before signalling READY so Phase A commit is instant.
    let _warmed = entity.state().await.expect("warm entity state");

    if mode == "commit_then_stall" {
        let _exposure = app
            .expose_outbox(
                "recipient",
                CommitThenStallResponder {
                    entity: app.entity::<RecipientAccount, _>("acct-1".to_owned()),
                },
            )
            .await
            .expect("child expose commit_then_stall");
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "READY").expect("write READY");
        stdout.flush().expect("flush READY");
        drop(stdout);
        // Wait until killed by parent after COMMITTED_BEFORE_KILL.
        pending::<()>().await;
    } else if mode == "barrier3" {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let recorded = Arc::new(AtomicUsize::new(0));
        let opened = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(Notify::new());
        let exposure = app
            .expose_outbox(
                "recipient",
                BarrierThreeResponder {
                    entity: app.entity::<RecipientAccount, _>("acct-1".to_owned()),
                    in_flight,
                    peak: Arc::clone(&peak),
                    recorded: Arc::clone(&recorded),
                    opened,
                    barrier,
                },
            )
            .await
            .expect("child expose barrier3");
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "READY").expect("write READY");
        stdout.flush().expect("flush READY");
        drop(stdout);

        // Wait until parent closes stdin to request clean summary + shutdown.
        spawn_blocking(|| {
            let mut buf = [0u8; 16];
            drop(std::io::stdin().read(&mut buf));
        })
        .await
        .expect("wait stdin EOF");

        let final_state = entity.state().await.expect("child read final state");
        let mut stdout = std::io::stdout().lock();
        writeln!(
            stdout,
            "SUMMARY peak={} applied={} balance={} recorded={}",
            peak.load(Ordering::Acquire),
            final_state.applied,
            final_state.balance,
            recorded.load(Ordering::Acquire),
        )
        .expect("write summary");
        stdout.flush().expect("flush summary");
        drop(stdout);

        exposure.withdraw().await.expect("child withdraw exposure");
        app.shutdown().await.expect("child shutdown");
    } else {
        panic!("unknown child mode: {mode}");
    }
}

// =============================================================================
// Test 1: End-to-End mTLS Law 2 Classification & Exposure Lifecycle
// =============================================================================

type InMemoryApp<A> = RunningApp<
    (bombay::HostedAggregate<A, InMemoryStore>, ()),
    bombay::durable::ConfiguredStore<InMemoryStore>,
    bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
>;
type InMemoryRelay = OutboxRelay<
    bombay::durable::MnesisOutbox<InMemoryStore>,
    bombay::remote::ZenohOutboxTransport<SimulatedMeshIdentity, SinglePeerResolver>,
>;

async fn verify_transport_accepted_semantics(
    dep: &str,
    recipient_app: &InMemoryApp<RecipientAccount>,
    sender_app: &InMemoryApp<OriginAccount>,
    outbox: &Arc<bombay::durable::MnesisOutbox<InMemoryStore>>,
    relay: &InMemoryRelay,
) {
    let ta_exposure = recipient_app
        .expose_outbox(
            "ackonly",
            ScriptedResponder {
                outcome: OutboxDeliveryOutcome::TransportAccepted,
                calls: Arc::new(AtomicUsize::new(0)),
                stall_first: AtomicBool::new(false),
                release_stall: None,
            },
        )
        .await
        .expect("expose ackonly");

    let origin_ack = sender_app.entity::<OriginAccount, _>("o-ack".to_owned());
    let ack_scope = OwnedStreamScope::new(dep, "ackonly", b"e-1".as_slice());
    let ack_drafts = vec![
        OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient: ack_scope.clone(),
                acknowledgement: PublicationAck::TransportAccepted,
            },
            b"ta-ok".as_slice(),
        ),
        OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient: ack_scope,
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            b"needs-commit".as_slice(),
        ),
    ];
    origin_ack
        .handle_with_outbox(Credit(1), &ack_drafts)
        .await
        .expect("commit ack drafts");
    let ack_ep = origin_ack
        .hosting_epoch()
        .await
        .expect("ack epoch")
        .expect("active ack epoch");

    let c_ack = relay
        .drain_origin(
            &origin_ack.outbox_scope(),
            ack_ep,
            OutboxTime::from_unix_millis(100),
        )
        .await
        .expect("drain ack origin");
    assert_eq!(c_ack.published, 1);
    assert_eq!(c_ack.awaiting, 1);
    let remaining = outbox
        .load_actionable(
            &origin_ack.outbox_scope(),
            OutboxTime::from_unix_millis(100),
            None,
            NonZeroUsize::new(10).expect("10"),
        )
        .await
        .expect("load actionable");
    assert_eq!(remaining.records().len(), 1);
    assert!(matches!(
        remaining.records()[0].head().progress(),
        OutboxProgress::Publishing(_)
    ));
    ta_exposure.withdraw().await.expect("withdraw ackonly");
}

async fn verify_unresolved_rejected_quarantines(
    dep: &str,
    recipient_app: &InMemoryApp<RecipientAccount>,
    sender_app: &InMemoryApp<OriginAccount>,
    relay: &InMemoryRelay,
) {
    let release_stall = Arc::new(Notify::new());
    let stall_then_reject = recipient_app
        .expose_outbox(
            "rejectlaw2",
            ScriptedResponder {
                outcome: OutboxDeliveryOutcome::Rejected,
                calls: Arc::new(AtomicUsize::new(0)),
                stall_first: AtomicBool::new(true),
                release_stall: Some(Arc::clone(&release_stall)),
            },
        )
        .await
        .expect("expose rejectlaw2");
    let origin_q = sender_app.entity::<OriginAccount, _>("o-quarantine".to_owned());
    let q_draft = vec![OutboxDraft::new(
        OwnedOutboxRoute::Durable {
            recipient: OwnedStreamScope::new(dep, "rejectlaw2", b"e-q".as_slice()),
            acknowledgement: PublicationAck::RecipientCommitted,
        },
        b"payload".as_slice(),
    )];
    origin_q
        .handle_with_outbox(Credit(1), &q_draft)
        .await
        .expect("commit quarantine draft");
    let q_ep = origin_q
        .hosting_epoch()
        .await
        .expect("q epoch")
        .expect("active q epoch");
    let q_c1 = relay
        .drain_origin(
            &origin_q.outbox_scope(),
            q_ep,
            OutboxTime::from_unix_millis(100),
        )
        .await
        .expect("q cycle 1");
    assert_eq!(q_c1.retried, 1);
    release_stall.notify_waiters();
    let q_c2 = relay
        .drain_origin(
            &origin_q.outbox_scope(),
            q_ep,
            OutboxTime::from_unix_millis(200),
        )
        .await
        .expect("q cycle 2");
    assert_eq!(q_c2.quarantined, 1);
    assert_eq!(q_c2.dead_lettered, 0);
    stall_then_reject
        .withdraw()
        .await
        .expect("withdraw rejectlaw2");
}

async fn enqueue_durable_drafts<Backend: PolicyInbox + Send + Sync + 'static>(
    origin: &bombay::durable::EntityRef<OriginAccount, Backend>,
    recipient: &OwnedStreamScope,
    amounts: &[u64],
) {
    for &amount in amounts {
        origin
            .handle_with_outbox(
                Credit(amount),
                &[OutboxDraft::new(
                    OwnedOutboxRoute::Durable {
                        recipient: recipient.clone(),
                        acknowledgement: PublicationAck::RecipientCommitted,
                    },
                    amount.to_be_bytes().as_slice(),
                )],
            )
            .await
            .expect("commit durable draft");
    }
}

async fn start_in_memory_peer_apps(
    dep: &str,
    addr: String,
    deny_recipient_method: Option<&'static str>,
) -> (InMemoryApp<RecipientAccount>, InMemoryApp<OriginAccount>) {
    let sender_aid = aid(SENDER_AID);
    let recipient_aid = aid(RECIPIENT_AID);
    let mut recipient_identity = SimulatedMeshIdentity::new(
        recipient_aid.clone(),
        deployment(dep),
        Network::peer(
            Some(endpoints(&Holder::Recipient, vec![addr.clone()])),
            None,
            deployment_roots(),
        ),
        SECRET,
    );
    if let Some(method) = deny_recipient_method {
        recipient_identity = recipient_identity.deny(method);
    }
    let recipient_app = App::new()
        .store(Store::new(InMemoryStore::new()))
        .test_identity(recipient_identity)
        .actor(RecipientAccount.namespace(namespace(dep, "recipient", recipient_aid)))
        .start()
        .await
        .expect("start recipient app");
    let sender_app = App::new()
        .store(Store::new(InMemoryStore::new()))
        .test_identity(SimulatedMeshIdentity::new(
            sender_aid.clone(),
            deployment(dep),
            Network::peer(
                None,
                Some(endpoints(&Holder::Caller, vec![addr])),
                deployment_roots(),
            ),
            SECRET,
        ))
        .actor(OriginAccount.namespace(namespace(dep, "origin", sender_aid)))
        .start()
        .await
        .expect("start sender app");
    (recipient_app, sender_app)
}

async fn verify_authorization_denial_maps_to_attempt(
    recipient_aid: NodeAid,
    retry: OutboxRetryPolicy,
) {
    let [deny_addr] = reserve_localhost_addresses::<1>();
    let (deny_recipient, deny_sender) =
        start_in_memory_peer_apps("outbox-deny", deny_addr, Some("deliver")).await;
    let deny_exp = deny_recipient
        .expose_outbox(
            "restricted",
            ScriptedResponder {
                outcome: OutboxDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                stall_first: AtomicBool::new(false),
                release_stall: None,
            },
        )
        .await
        .expect("expose restricted");
    let deny_origin = deny_sender.entity::<OriginAccount, _>("o-deny".to_owned());
    let restricted = OwnedStreamScope::new("outbox-deny", "restricted", b"x".as_slice());
    enqueue_durable_drafts(&deny_origin, &restricted, &[1]).await;
    let deny_epoch = deny_origin
        .hosting_epoch()
        .await
        .expect("deny epoch")
        .expect("active deny epoch");
    let deny_outbox = Arc::new(deny_sender.outbox_for::<OriginAccount, _>());
    let deny_relay = OutboxRelay::new(
        Arc::clone(&deny_outbox),
        Arc::new(
            deny_sender
                .outbox_transport(SinglePeerResolver {
                    target: recipient_aid,
                })
                .with_timeout(TRANSPORT_TIMEOUT)
                .expect("timeout"),
        ),
        OutboxRelayConfig::standard().with_retry(retry),
    );
    let c_deny = deny_relay
        .drain_origin(
            &deny_origin.outbox_scope(),
            deny_epoch,
            OutboxTime::from_unix_millis(100),
        )
        .await
        .expect("deny cycle");
    assert_eq!(c_deny.retried, 1);
    let deny_rows = deny_outbox
        .load_actionable(
            &deny_origin.outbox_scope(),
            OutboxTime::from_unix_millis(10_000),
            None,
            NonZeroUsize::new(4).expect("4"),
        )
        .await
        .expect("load deny rows");
    assert!(matches!(
        deny_rows.records()[0].head().progress(),
        OutboxProgress::RetryAt {
            prior: PriorPublication::NoUnresolvedAttempt,
            ..
        }
    ));
    deny_exp.withdraw().await.expect("withdraw deny exp");
    deny_sender.shutdown().await.expect("shutdown deny sender");
    deny_recipient
        .shutdown()
        .await
        .expect("shutdown deny recipient");
}

async fn verify_reexpose_after_withdraw(
    recipient_app: &InMemoryApp<RecipientAccount>,
    sender_app: &InMemoryApp<OriginAccount>,
    recipient_entity: &bombay::durable::EntityRef<RecipientAccount, InMemoryStore>,
    relay: &InMemoryRelay,
) {
    let re_exposed = recipient_app
        .expose_outbox(
            "recipient",
            DurableRecipientResponder {
                entity: recipient_app.entity::<RecipientAccount, _>("r-1".to_owned()),
            },
        )
        .await
        .expect("re-expose recipient");
    let origin_re = sender_app.entity::<OriginAccount, _>("o-re".to_owned());
    enqueue_durable_drafts(&origin_re, &recipient_entity.outbox_scope(), &[25]).await;
    let re_ep = origin_re
        .hosting_epoch()
        .await
        .expect("re epoch")
        .expect("active re epoch");
    assert_eq!(
        relay
            .drain_origin(
                &origin_re.outbox_scope(),
                re_ep,
                OutboxTime::from_unix_millis(100),
            )
            .await
            .expect("drain after re-expose")
            .published,
        1
    );
    assert_eq!(
        recipient_entity.state().await.expect("state"),
        AccountState {
            balance: 75,
            applied: 2,
        }
    );
    re_exposed.withdraw().await.expect("withdraw re-exposed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn end_to_end_mtls_law2_classification_and_exposure_lifecycle() {
    timeout(TEST_BOUND, async {
        let dep = "outbox-law2";
        let [addr] = reserve_localhost_addresses::<1>();
        let recipient_aid = aid(RECIPIENT_AID);
        let (recipient_app, sender_app) = start_in_memory_peer_apps(dep, addr, None).await;

        let durable_exposure = recipient_app
            .expose_outbox(
                "recipient",
                DurableRecipientResponder {
                    entity: recipient_app.entity::<RecipientAccount, _>("r-1".to_owned()),
                },
            )
            .await
            .expect("expose recipient outbox");
        let origin = sender_app.entity::<OriginAccount, _>("o-1".to_owned());
        let recipient_entity = recipient_app.entity::<RecipientAccount, _>("r-1".to_owned());
        let outbox = Arc::new(sender_app.outbox_for::<OriginAccount, _>());
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(2).expect("2 attempts"),
            Duration::from_millis(10),
            Duration::from_millis(50),
            TerminalPoisonDisposition::DeadLetter,
        )
        .expect("retry policy");
        let relay = OutboxRelay::new(
            Arc::clone(&outbox),
            Arc::new(
                sender_app
                    .outbox_transport(SinglePeerResolver {
                        target: recipient_aid.clone(),
                    })
                    .with_timeout(TRANSPORT_TIMEOUT)
                    .expect("positive timeout"),
            ),
            OutboxRelayConfig::standard().with_retry(retry),
        );

        let drafts = vec![
            OutboxDraft::new(
                OwnedOutboxRoute::Durable {
                    recipient: recipient_entity.outbox_scope(),
                    acknowledgement: PublicationAck::RecipientCommitted,
                },
                50u64.to_be_bytes().as_slice(),
            ),
            OutboxDraft::new(
                OwnedOutboxRoute::Durable {
                    recipient: recipient_entity.outbox_scope(),
                    acknowledgement: PublicationAck::RecipientCommitted,
                },
                0u64.to_be_bytes().as_slice(),
            ),
        ];
        origin
            .handle_with_outbox(Credit(100), &drafts)
            .await
            .expect("commit origin with 2 drafts");
        let ep = origin
            .hosting_epoch()
            .await
            .expect("epoch")
            .expect("active");
        let c1 = relay
            .drain_origin(
                &origin.outbox_scope(),
                ep,
                OutboxTime::from_unix_millis(100),
            )
            .await
            .expect("cycle 1");
        assert_eq!(c1.published, 1);
        assert_eq!(c1.retried, 1);
        assert_eq!(
            recipient_entity.state().await.expect("state"),
            AccountState {
                balance: 50,
                applied: 1,
            }
        );

        verify_transport_accepted_semantics(dep, &recipient_app, &sender_app, &outbox, &relay)
            .await;
        verify_unresolved_rejected_quarantines(dep, &recipient_app, &sender_app, &relay).await;
        durable_exposure.withdraw().await.expect("withdraw durable");
        verify_reexpose_after_withdraw(&recipient_app, &sender_app, &recipient_entity, &relay)
            .await;
        verify_authorization_denial_maps_to_attempt(recipient_aid, retry).await;

        sender_app.shutdown().await.expect("shutdown sender");
        recipient_app.shutdown().await.expect("shutdown recipient");
    })
    .await
    .expect("test 1 completed within bound");
}

// =============================================================================
// Test 2: `C-05` Two-Process mTLS Crash/Reconnect + `OUT-02` + `OUT-04` + `OUT-05`
// =============================================================================

fn spawn_recipient_child(exe: &Path, mode: &str, addr: &str, store_path: &Path) -> Child {
    Command::new(exe)
        .args([
            "--exact",
            "outbox_recipient_child_worker",
            "--ignored",
            "--nocapture",
        ])
        .env_remove("RUST_LOG")
        .env(ENV_CHILD_ROLE, "recipient")
        .env(ENV_CHILD_MODE, mode)
        .env(ENV_CHILD_ADDR, addr)
        .env(ENV_CHILD_STORE, store_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn recipient child")
}

struct TwoNodeFixture<'a> {
    dep: &'a str,
    addr: &'a str,
    exe: &'a Path,
    recipient_dir: &'a Path,
    sender_dir: &'a Path,
    relay_config: OutboxRelayConfig,
    clock: &'a FixedOutboxClock,
}

type FjallSenderApp = RunningApp<
    (bombay::HostedAggregate<OriginAccount, FjallStore>, ()),
    bombay::durable::ConfiguredStore<FjallStore>,
    bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
>;

async fn start_fjall_sender_app(fixture: &TwoNodeFixture<'_>) -> FjallSenderApp {
    let sender_aid = aid(SENDER_AID);
    let sender_store = FjallStore::builder(fixture.sender_dir)
        .open()
        .expect("open sender fjall")
        .into_store();
    App::new()
        .store(sender_store)
        .test_identity(
            SimulatedMeshIdentity::new(
                sender_aid.clone(),
                deployment(fixture.dep),
                Network::peer(
                    None,
                    Some(endpoints(&Holder::Caller, vec![fixture.addr.to_owned()])),
                    deployment_roots(),
                ),
                SECRET,
            )
            .with_discovery_epoch(DiscoveryEpoch::Volatile),
        )
        .actor(OriginAccount.namespace(namespace(fixture.dep, "origin", sender_aid)))
        .start()
        .await
        .expect("start sender app")
}

async fn assert_phase_b_outbox_state(
    outbox: &bombay::durable::MnesisOutbox<FjallStore>,
    origin_scope: &OwnedStreamScope,
) {
    let after_b = outbox
        .load_actionable(
            origin_scope,
            OutboxTime::from_unix_millis(100_000),
            None,
            NonZeroUsize::new(32).expect("32"),
        )
        .await
        .expect("load after phase B");
    assert_eq!(after_b.records().len(), 13);
    let unresolved = after_b
        .records()
        .iter()
        .filter(|rec| {
            matches!(
                rec.head().progress(),
                OutboxProgress::RetryAt {
                    prior: PriorPublication::Unresolved,
                    ..
                }
            )
        })
        .count();
    let fresh = after_b
        .records()
        .iter()
        .filter(|rec| {
            matches!(
                rec.head().progress(),
                OutboxProgress::RetryAt {
                    prior: PriorPublication::NoUnresolvedAttempt,
                    ..
                }
            )
        })
        .count();
    assert_eq!(unresolved, 1);
    assert_eq!(fresh, 12);
}

async fn run_phase_a_and_b_crash_outage(fixture: &TwoNodeFixture<'_>) -> OwnedStreamScope {
    let recipient_aid = aid(RECIPIENT_AID);
    let recipient_scope = OwnedStreamScope::new(fixture.dep, "recipient", b"acct-1".as_slice());

    let mut child1 = spawn_recipient_child(
        fixture.exe,
        "commit_then_stall",
        fixture.addr,
        fixture.recipient_dir,
    );
    let child1_stdout = BufReader::new(child1.stdout.take().expect("child1 stdout"));
    let mut reaper1 = ChildReaper::new(child1);
    let (child1_stdout, ready_line) = read_marker_async(child1_stdout, "READY").await;
    assert_eq!(ready_line, "READY");

    let sender_app_1 = start_fjall_sender_app(fixture).await;
    let origin_1 = sender_app_1.entity::<OriginAccount, _>("o-1".to_owned());
    let outbox_1 = Arc::new(sender_app_1.outbox_for::<OriginAccount, _>());
    let relay_1 = OutboxRelay::new(
        Arc::clone(&outbox_1),
        Arc::new(
            sender_app_1
                .outbox_transport(SinglePeerResolver {
                    target: recipient_aid.clone(),
                })
                .with_timeout(Duration::from_millis(1_500))
                .expect("timeout"),
        ),
        fixture.relay_config,
    );

    enqueue_durable_drafts(&origin_1, &recipient_scope, &[10]).await;
    let ep_1 = origin_1
        .hosting_epoch()
        .await
        .expect("ep1")
        .expect("active");
    let origin_scope = origin_1.outbox_scope();
    let drain_task = tokio::spawn({
        let scope = origin_scope.clone();
        let now = fixture.clock.now();
        async move { relay_1.drain_origin(&scope, ep_1, now).await }
    });

    let (_child1_stdout, committed_line) =
        read_marker_async(child1_stdout, "COMMITTED_BEFORE_KILL").await;
    assert_eq!(committed_line, "COMMITTED_BEFORE_KILL");
    reaper1.kill_and_wait();

    let report_a = drain_task.await.expect("join phase A").expect("phase A ok");
    assert_eq!((report_a.published, report_a.retried), (0, 1));

    let outage_amounts: Vec<u64> = (2u64..=13).map(|idx| idx * 10).collect();
    enqueue_durable_drafts(&origin_1, &recipient_scope, &outage_amounts).await;
    fixture.clock.advance(Duration::from_secs(1));
    let relay_b = OutboxRelay::new(
        Arc::clone(&outbox_1),
        Arc::new(
            sender_app_1
                .outbox_transport(SinglePeerResolver {
                    target: recipient_aid,
                })
                .with_timeout(Duration::from_millis(400))
                .expect("timeout"),
        ),
        fixture.relay_config,
    );
    let report_b = relay_b
        .drain_origin(&origin_scope, ep_1, fixture.clock.now())
        .await
        .expect("phase B outage drain");
    assert_eq!((report_b.published, report_b.retried), (0, 13));
    assert_phase_b_outbox_state(&outbox_1, &origin_scope).await;

    drop(relay_b);
    drop(outbox_1);
    drop(origin_1);
    sender_app_1.shutdown().await.expect("shutdown sender 1");
    origin_scope
}

async fn verify_persisted_recipient_state(dep: &str, recipient_dir: &Path) {
    let verify_store = FjallStore::builder(recipient_dir)
        .open()
        .expect("reopen recipient fjall for verification")
        .into_store();
    let verify_app = App::new()
        .store(verify_store)
        .actor(RecipientAccount.namespace(namespace(dep, "recipient", aid(RECIPIENT_AID))))
        .start()
        .await
        .expect("start verify app");
    assert_eq!(
        verify_app
            .entity::<RecipientAccount, _>("acct-1".to_owned())
            .state()
            .await
            .expect("read persisted recipient state"),
        AccountState {
            balance: 910,
            applied: 13,
        }
    );
    verify_app.shutdown().await.expect("shutdown verify app");
}

async fn run_phase_c_reconnect_and_verify(
    fixture: &TwoNodeFixture<'_>,
    origin_scope: &OwnedStreamScope,
) {
    let mut child2 =
        spawn_recipient_child(fixture.exe, "barrier3", fixture.addr, fixture.recipient_dir);
    let child2_stdin = child2.stdin.take().expect("child2 stdin");
    let child2_stdout = BufReader::new(child2.stdout.take().expect("child2 stdout"));
    let mut reaper2 = ChildReaper::new(child2);
    let (child2_stdout, ready_line_2) = read_marker_async(child2_stdout, "READY").await;
    assert_eq!(ready_line_2, "READY");

    let sender_app_2 = start_fjall_sender_app(fixture).await;
    let outbox_2 = Arc::new(sender_app_2.outbox_for::<OriginAccount, _>());
    let ep_2 = outbox_2
        .load_actionable(
            origin_scope,
            OutboxTime::from_unix_millis(u64::MAX / 2),
            None,
            NonZeroUsize::new(1).expect("1"),
        )
        .await
        .expect("read reopened origin authority epoch")
        .authority_epoch()
        .expect("persisted origin authority epoch after sender reopen");
    let relay_2 = OutboxRelay::new(
        Arc::clone(&outbox_2),
        Arc::new(
            sender_app_2
                .outbox_transport(SinglePeerResolver {
                    target: aid(RECIPIENT_AID),
                })
                .with_timeout(Duration::from_secs(3))
                .expect("timeout"),
        ),
        fixture.relay_config,
    );

    fixture.clock.advance(Duration::from_secs(10));
    let mut total_published = 0usize;
    for _ in 0..8 {
        let report = relay_2
            .drain_origin(origin_scope, ep_2, fixture.clock.now())
            .await
            .expect("phase C drain");
        total_published += report.published;
        let pending_rows = outbox_2
            .load_actionable(
                origin_scope,
                OutboxTime::from_unix_millis(u64::MAX / 2),
                None,
                NonZeroUsize::new(32).expect("32"),
            )
            .await
            .expect("check remaining actionable");
        if pending_rows.records().is_empty() {
            break;
        }
        fixture.clock.advance(Duration::from_secs(1));
    }
    assert_eq!(total_published, 13);

    drop(child2_stdin);
    let (_child2_stdout, summary_line) = read_marker_async(child2_stdout, "SUMMARY ").await;
    reaper2.wait_success();
    assert_eq!(
        summary_line,
        "SUMMARY peak=3 applied=13 balance=910 recorded=1"
    );
    sender_app_2.shutdown().await.expect("shutdown sender 2");
    verify_persisted_recipient_state(fixture.dep, fixture.recipient_dir).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_node_os_mtls_crash_reconnect_outbox_drain_and_dedup() {
    timeout(TEST_BOUND, async {
        let [addr] = reserve_localhost_addresses::<1>();
        let recipient_dir = tempdir().expect("recipient tempdir");
        let sender_dir = tempdir().expect("sender tempdir");
        let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(1_000));
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(8).expect("8 attempts"),
            Duration::from_millis(50),
            Duration::from_millis(200),
            TerminalPoisonDisposition::Quarantine,
        )
        .expect("retry policy");
        let exe = std::env::current_exe().expect("current test binary path");
        let fixture = TwoNodeFixture {
            dep: "outbox-two-proc",
            addr: &addr,
            exe: &exe,
            recipient_dir: recipient_dir.path(),
            sender_dir: sender_dir.path(),
            relay_config: OutboxRelayConfig::standard()
                .with_max_in_flight(NonZeroUsize::new(3).expect("3"))
                .with_batch_limit(NonZeroUsize::new(32).expect("32"))
                .with_retry(retry),
            clock: &clock,
        };
        let origin_scope = run_phase_a_and_b_crash_outage(&fixture).await;
        run_phase_c_reconnect_and_verify(&fixture, &origin_scope).await;
    })
    .await
    .expect("two-process crash/reconnect test completed within bound");
}

// =============================================================================
// Test 3: True `Network::router` mTLS Outage & Reconnect (`C-05` Router Drop)
// =============================================================================

async fn start_mtls_router(
    dep: &str,
    addr: String,
) -> RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>> {
    App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aid(ROUTER_AID),
            deployment(dep),
            Network::router(
                endpoints(&Holder::Router, vec![addr]),
                None,
                deployment_roots(),
            ),
            SECRET,
        ))
        .start()
        .await
        .expect("start router")
}

async fn start_router_client_apps(
    dep: &str,
    router_addr: &str,
) -> (InMemoryApp<RecipientAccount>, InMemoryApp<OriginAccount>) {
    let sender_aid = aid(SENDER_AID);
    let recipient_aid = aid(RECIPIENT_AID);
    let recipient_app = App::new()
        .store(Store::new(InMemoryStore::new()))
        .test_identity(SimulatedMeshIdentity::new(
            recipient_aid.clone(),
            deployment(dep),
            Network::client(
                endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
                deployment_roots(),
            ),
            SECRET,
        ))
        .actor(RecipientAccount.namespace(namespace(dep, "recipient", recipient_aid)))
        .start()
        .await
        .expect("start recipient client");
    let sender_app = App::new()
        .store(Store::new(InMemoryStore::new()))
        .test_identity(SimulatedMeshIdentity::new(
            sender_aid.clone(),
            deployment(dep),
            Network::client(
                endpoints(&Holder::Caller, vec![router_addr.to_owned()]),
                deployment_roots(),
            ),
            SECRET,
        ))
        .actor(OriginAccount.namespace(namespace(dep, "origin", sender_aid)))
        .start()
        .await
        .expect("start sender client");
    (recipient_app, sender_app)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn network_router_mtls_outage_and_reconnect_drains_backlog_without_double_apply() {
    timeout(TEST_BOUND, async {
        let dep = "outbox-router";
        let [router_addr] = reserve_localhost_addresses::<1>();
        let router_1 = start_mtls_router(dep, router_addr.clone()).await;
        let (recipient_app, sender_app) = start_router_client_apps(dep, &router_addr).await;

        let exposure = recipient_app
            .expose_outbox(
                "recipient",
                DurableRecipientResponder {
                    entity: recipient_app.entity::<RecipientAccount, _>("r-router".to_owned()),
                },
            )
            .await
            .expect("expose recipient over router");
        let origin = sender_app.entity::<OriginAccount, _>("o-router".to_owned());
        let recipient = recipient_app.entity::<RecipientAccount, _>("r-router".to_owned());
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(20).expect("20 attempts"),
            Duration::from_millis(20),
            Duration::from_millis(100),
            TerminalPoisonDisposition::Quarantine,
        )
        .expect("retry");
        let relay = OutboxRelay::new(
            Arc::new(sender_app.outbox_for::<OriginAccount, _>()),
            Arc::new(
                sender_app
                    .outbox_transport(SinglePeerResolver {
                        target: aid(RECIPIENT_AID),
                    })
                    .with_timeout(TRANSPORT_TIMEOUT)
                    .expect("timeout"),
            ),
            OutboxRelayConfig::standard().with_retry(retry),
        );
        let clock = FixedOutboxClock::new(OutboxTime::from_unix_millis(1_000));

        enqueue_durable_drafts(&origin, &recipient.outbox_scope(), &[100]).await;
        let ep = origin.hosting_epoch().await.expect("ep").expect("active");
        assert_eq!(
            relay
                .drain_origin(&origin.outbox_scope(), ep, clock.now())
                .await
                .expect("baseline drain")
                .published,
            1
        );

        router_1.shutdown().await.expect("drop router");
        enqueue_durable_drafts(&origin, &recipient.outbox_scope(), &[10, 20, 30, 40, 50]).await;
        assert_eq!(
            relay
                .drain_origin(&origin.outbox_scope(), ep, clock.now())
                .await
                .expect("outage cycle")
                .published,
            0
        );

        let router_2 = start_mtls_router(dep, router_addr).await;
        let mut published_after_reconnect = 0usize;
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            clock.advance(Duration::from_secs(1));
            published_after_reconnect += relay
                .drain_origin(&origin.outbox_scope(), ep, clock.now())
                .await
                .expect("reconnect drain")
                .published;
            if published_after_reconnect == 5 {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(published_after_reconnect, 5);
        assert_eq!(
            recipient.state().await.expect("recipient final state"),
            AccountState {
                balance: 250,
                applied: 6,
            }
        );

        exposure.withdraw().await.expect("withdraw exposure");
        sender_app.shutdown().await.expect("shutdown sender");
        recipient_app.shutdown().await.expect("shutdown recipient");
        router_2.shutdown().await.expect("shutdown router 2");
    })
    .await
    .expect("router outage/reconnect test completed within bound");
}

// =============================================================================
// Test 4: Law 2 & Volatile Reconnect Defect Inversions
// =============================================================================

#[test]
fn defect_inversion_omitting_invalidate_route_pins_stale_volatile_runtime() {
    let dep = deployment("outbox-inv");
    let tenant = TenantId::default();
    let target = aid(RECIPIENT_AID);
    let protocol = outbox_protocol_name("recipient").expect("protocol");
    let endpoint = AdvertisementEndpoint::try_from(
        format!("bombay/v1/outbox-inv/{RECIPIENT_AID}").into_boxed_str(),
    )
    .expect("endpoint");
    let rt1 = RuntimeSessionId::try_from(Box::from("rt-before-crash")).expect("rt1");
    let rt2 = RuntimeSessionId::try_from(Box::from("rt-after-crash")).expect("rt2");

    let make_adv = |runtime: RuntimeSessionId| {
        NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: dep.clone(),
                tenant: tenant.clone(),
                node: target.clone(),
                runtime,
                version: AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
                wire_version: NonZeroU64::MIN,
                route: AdvertisementRouteInput::Direct {
                    endpoints: vec![endpoint.clone()],
                    protocols: vec![AdvertisedProtocol {
                        protocol: protocol.clone(),
                        schema_version: NonZeroU64::MIN,
                    }],
                    forwarding: ForwardingSupport::Disabled,
                },
                ttl_millis: NonZeroU64::new(30_000).expect("ttl"),
                expires_at: AuthorityTime(u64::MAX),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid adv")
    };

    let now = RouteTime {
        monotonic_millis: 100,
        authority: AuthorityTime(1),
    };
    let requirement = CompatibilityRequirement {
        deployment: &dep,
        tenant: &tenant,
        wire_version: NonZeroU64::MIN,
        protocol: &protocol,
        schema_version: NonZeroU64::MIN,
    };

    // Defect simulation: WITHOUT `invalidate`, `rt1` remains pinned and `rt2` is refused as collision!
    let mut cache_without_invalidation =
        RouteCache::new(dep.clone(), tenant.clone(), RouteCacheConfig::standard());
    assert_eq!(
        cache_without_invalidation
            .apply_advertisement(make_adv(rt1.clone()), AuthorityTime(u64::MAX), now)
            .outcome,
        RouteUpdateOutcome::Accepted
    );
    assert_ne!(
        cache_without_invalidation
            .apply_advertisement(make_adv(rt2.clone()), AuthorityTime(u64::MAX), now)
            .outcome,
        RouteUpdateOutcome::Accepted,
        "defect inversion: without invalidate_route, volatile restart rt2 cannot displace pinned rt1"
    );

    // Real behavior: WITH `invalidate`, `rt2` is admitted immediately after crash/restart.
    let mut cache_with_invalidation =
        RouteCache::new(dep.clone(), tenant.clone(), RouteCacheConfig::standard());
    assert_eq!(
        cache_with_invalidation
            .apply_advertisement(make_adv(rt1.clone()), AuthorityTime(u64::MAX), now)
            .outcome,
        RouteUpdateOutcome::Accepted
    );
    cache_with_invalidation.invalidate(&target, &rt1);
    assert_eq!(
        cache_with_invalidation
            .apply_advertisement(make_adv(rt2.clone()), AuthorityTime(u64::MAX), now)
            .outcome,
        RouteUpdateOutcome::Accepted
    );
    assert!(matches!(
        cache_with_invalidation.resolve(&target, &requirement, now),
        RouteResolution::Ready { advertisement, .. } if advertisement.runtime() == &rt2
    ));
}

#[test]
fn defect_inversion_token_refusal_would_erase_prior_unresolved_under_dead_letter() {
    let origin = OwnedStreamScope::new("outbox-inv", "orders", b"ord-1".as_slice());
    let recipient = OwnedStreamScope::new("outbox-inv", "recipient", b"acct-1".as_slice());
    let token = OwnedDeliveryToken::new(
        origin.clone(),
        CommandId::new(CommandGeneration::new(NonZeroU64::MIN), NonZeroU128::MIN),
        0,
    );
    let ep = HostingEpoch::new(NonZeroU64::MIN);
    let intent = OutboxIntent::new(
        token.as_token(),
        OutboxRoute::Durable {
            recipient: recipient.as_scope(),
            acknowledgement: PublicationAck::RecipientCommitted,
        },
        b"payload",
    );
    let stamp = OutboxStamp::new(token.as_token(), ep, 2);
    let head = bombay::ports::outbox::OutboxHead::new(
        stamp,
        OutboxProgress::Publishing(PriorPublication::Unresolved),
    );
    let authority = OutboxAuthority::new(origin.as_scope(), Some(ep));
    let machine = OutboxRelayMachine::new(&intent, ep);

    // Defect simulation: emitting `PublicationRefusal::Token` erases `PriorPublication::Unresolved`
    // and falsely transitions to `DeadLettered`!
    let token_decision = machine
        .decide(
            authority,
            &head,
            OutboxEvent::Publication {
                attempt: stamp,
                observation: PublicationObservation::Refused {
                    evidence: PublicationRefusal::Token,
                    disposition: PoisonDisposition::DeadLetter,
                },
            },
        )
        .expect("token refusal decision");
    assert!(matches!(
        token_decision,
        OutboxDecision::Write(update) if update.next().progress() == OutboxProgress::DeadLettered
    ));

    // Real behavior: emitting `PublicationRefusal::Attempt` preserves `PriorPublication::Unresolved`:
    // `DeadLetter` is refused by Layer 2a (`OutboxRefusal::UnresolvedPriorPublication`) and
    // `Quarantine` escalates to `Quarantined(Poison(PriorPublication::Unresolved))`.
    let attempt_dead_letter = machine.decide(
        authority,
        &head,
        OutboxEvent::Publication {
            attempt: stamp,
            observation: PublicationObservation::Refused {
                evidence: PublicationRefusal::Attempt,
                disposition: PoisonDisposition::DeadLetter,
            },
        },
    );
    assert_eq!(
        attempt_dead_letter,
        Err(bombay::ports::outbox::OutboxRefusal::UnresolvedPriorPublication)
    );
    let attempt_quarantine = machine
        .decide(
            authority,
            &head,
            OutboxEvent::Publication {
                attempt: stamp,
                observation: PublicationObservation::Refused {
                    evidence: PublicationRefusal::Attempt,
                    disposition: PoisonDisposition::Quarantine,
                },
            },
        )
        .expect("attempt quarantine decision");
    assert!(matches!(
        attempt_quarantine,
        OutboxDecision::Write(update)
            if update.next().progress()
                == OutboxProgress::Quarantined(OutboxQuarantine::Poison(
                    PriorPublication::Unresolved
                ))
    ));
}
