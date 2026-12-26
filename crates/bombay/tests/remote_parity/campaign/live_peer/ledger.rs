//! Live C-05 children (`#486` Step 3e). Each keeps its ledger in a `FjallStore` directory that the
//! orchestrator owns, so the ledger outlives a SIGKILL. The caller commits outbox intents and relays
//! them only on command, so a crash can fall between a commit and its relay. The host applies each
//! delivery through the production recipient deduplication (`OUT-05`).

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU8, AtomicU64};
use core::time::Duration;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use bombay_durable_drivers::fjall::FjallStore;
use mnesis_store::{RawEventStore, Store};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as DeliveryGate;
use tokio::time::sleep;

use crate::durable::{Decision, EntityRef, Handled, OutboxDelivery};
use crate::ports::identity::{NodeAid, OperationPermission};
use crate::ports::outbox::{OutboxRelay, OutboxTime, OwnedStreamScope};
use crate::prelude::Hosted;
use crate::remote::{
    CallOutput, DispatchError, InboundCall, OperationMutability, RemoteActor, RemoteProtocol,
    RemoteRef,
};
use crate::remote_adapter::mesh::node_key;
use crate::remote_adapter::{
    InboundOutboxDelivery, MeshIdentity, Network, OutboxDeliveryOutcome, OutboxPeerResolver,
    OutboxResponder, ResolvedOutboxPeer, actor_key, outbox_key,
};
use crate::{ActorRef, App, LocalCallError, LocalClient, RegisteredActor};

use super::super::super::peer::{
    CALLER_AID, HOST_AID, HostPolicy, ParityCallerIdentity, ParityHostIdentity, ProofMode,
    endpoints_for, host_identity, parity_deployment, parse_aid, roots_for, spawn_stdin_lines,
};
use super::super::durable_evidence::Credit;
use super::super::durable_ledger::{OriginLedger, RecipientLedger};
use super::super::durable_sim::{
    LEDGER_ID, ORIGIN_FAMILY, RECIPIENT_FAMILY, commit_credit, drain_cycle, ledger_namespace,
    recipient_scope, relay_config,
};
use super::super::law::{CallId, CallerOutcome, PreSendRefusal, classify_remote_call};
use super::{
    CAMPAIGN_CALL_TIMEOUT, CAMPAIGN_ROUTE_TTL_MILLIS, CallBudget, CallerGrant, CampaignLine,
    HostApply, LiveCallerCommand, LiveHostCommand, POLL, RECOVERY_CALL_TIMEOUT,
    RecordingHostIdentity, SettledRead, another_call_fits, drain_observed, emit, emit_peer_ready,
    next_command, phase_deadline,
};

/// Never written by the orchestrator, which numbers calls from one; a warm-up reads it.
const WARM_UP_CALL: CallId = CallId(0);

/// A ledger host generation and the `FjallStore` directory that every generation reopens.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(in super::super) struct LedgerHostLaunch {
    pub(in super::super) generation: u8,
    pub(in super::super) store: PathBuf,
}

/// Caller-side protocol of the host's [`HostedLedgerReader`]: the recipient total after `call`.
#[derive(Clone, Debug, Default)]
struct LedgerReader {
    settled: BTreeMap<CallId, u64>,
}

#[bombay::actor(remote)]
impl LedgerReader {
    fn settled(&self, call: CallId) -> Option<u64> {
        self.settled.get(&call).copied()
    }
}

type RecipientEntity = EntityRef<RecipientLedger, FjallStore>;

/// Set once before the host reports ready: a remote dispatch cannot reach the store any other way.
static RECIPIENT: OnceLock<RecipientEntity> = OnceLock::new();

/// Reads the persisted recipient ledger, which a store read does outside any `Behavior`.
struct HostedLedgerReader(LedgerReader);

impl RegisteredActor for HostedLedgerReader {
    type Behavior = <LedgerReader as RegisteredActor>::Behavior;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.into_behavior()
    }
}

impl RemoteProtocol for HostedLedgerReader {
    const PROTOCOL: &'static str = <LedgerReader as RemoteProtocol>::PROTOCOL;
    const SCHEMA_VERSION: NonZeroU64 = <LedgerReader as RemoteProtocol>::SCHEMA_VERSION;
    type RemoteClient<Id: MeshIdentity> = <LedgerReader as RemoteProtocol>::RemoteClient<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        <LedgerReader as RemoteProtocol>::operation_permission(method)
    }

    fn operation_mutability(method: &str) -> Option<OperationMutability> {
        <LedgerReader as RemoteProtocol>::operation_mutability(method)
    }
}

impl RemoteActor for HostedLedgerReader {
    async fn dispatch(
        _actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        if call.method() != "settled" {
            return Err(DispatchError::UnknownMethod(call.method().into()));
        }
        let (wanted,): (CallId,) = call.arguments().map_err(DispatchError::Arguments)?;
        let recipient = RECIPIENT.get().ok_or(LocalCallError::Closed)?;
        let ledger = recipient
            .state()
            .await
            .expect("the ledger host reads its recipient ledger");
        CallOutput::encode(&ledger.settled.get(&wanted).copied()).map_err(DispatchError::Output)
    }
}

/// Applies each verified delivery once and records the apply before it answers. A delivery
/// holds `gate` from its decode to its record, so a report taken under the gate misses no
/// apply that already began.
struct LedgerResponder {
    recipient: RecipientEntity,
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    gate: Arc<DeliveryGate<()>>,
}

impl OutboxResponder for LedgerResponder {
    async fn deliver(&self, delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        let _delivering = self.gate.lock().await;
        if *delivery.recipient() != self.recipient.outbox_scope() {
            return OutboxDeliveryOutcome::Rejected;
        }
        let Ok(credit) = serde_json::from_slice::<Credit>(delivery.payload()) else {
            return OutboxDeliveryOutcome::Rejected;
        };
        let token = OutboxDelivery {
            token: delivery.token(),
            payload: delivery.payload(),
        };
        match self.recipient.deliver_outbox(token, credit).await {
            Ok(Handled::Decided(Decision::Changed(ledger))) => {
                let applied = CampaignLine::Applied(HostApply {
                    call: credit.call,
                    value: ledger.settled[&credit.call],
                });
                self.observed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(applied);
                OutboxDeliveryOutcome::Committed
            }
            Ok(Handled::Decided(Decision::NoOp(_))) => panic!("a credit always changes the ledger"),
            Ok(Handled::Decided(Decision::Rejected(rejection))) => match rejection {},
            Ok(Handled::Recorded(_)) => OutboxDeliveryOutcome::Recorded,
            Err(error) => {
                eprintln!("ledger host left a delivery uncertain: {error:?}");
                OutboxDeliveryOutcome::Uncertain
            }
        }
    }
}

/// Every campaign credit goes to the one host.
struct HostResolver {
    host: NodeAid,
}

impl OutboxPeerResolver for HostResolver {
    type Error = Infallible;

    fn resolve(
        &self,
        _recipient: &OwnedStreamScope,
    ) -> impl Future<Output = Result<ResolvedOutboxPeer, Infallible>> + Send {
        ready(Ok(ResolvedOutboxPeer::new(self.host.clone())))
    }
}

/// The routes the ledger host declares: its reader, its outbox and its discovery pull.
#[must_use]
pub(in super::super) fn ledger_host_routes() -> Vec<String> {
    let deployment = parity_deployment();
    let host = parse_aid(HOST_AID);
    vec![
        String::from(
            actor_key(
                &deployment,
                &host,
                <LedgerReader as RemoteProtocol>::PROTOCOL,
            )
            .expect("valid ledger reader route"),
        ),
        String::from(
            outbox_key(&deployment, &host, RECIPIENT_FAMILY).expect("valid ledger outbox route"),
        ),
        String::from(node_key(&deployment, &host).expect("valid ledger host discovery route")),
    ]
}

/// The identity of a durable caller child.
pub(super) fn caller_identity(addr: &str, certs: &Path) -> ParityCallerIdentity {
    let network = Network::client(endpoints_for(certs, "caller", addr), roots_for(certs));
    ParityCallerIdentity::new(
        parse_aid(CALLER_AID),
        network,
        Arc::new(AtomicU8::new(ProofMode::Authentic as u8)),
    )
    .with_max_route_ttl(CAMPAIGN_ROUTE_TTL_MILLIS)
}

/// The identity of a durable host child, which records each refusal in `observed`.
pub(super) fn recording_identity(
    addr: &str,
    certs: &Path,
    generation: u8,
    observed: &Arc<Mutex<Vec<CampaignLine>>>,
) -> RecordingHostIdentity<ParityHostIdentity> {
    RecordingHostIdentity {
        inner: host_identity(addr, certs, HostPolicy::AllowAll),
        observed: Arc::clone(observed),
        generation: NonZeroU64::new(u64::from(generation))
            .expect("durable host generations start at one"),
        caller_grant: Arc::new(AtomicU8::new(CallerGrant::Authorized as u8)),
        schema_version: Arc::new(AtomicU64::new(NonZeroU64::MIN.get())),
    }
}

pub(in super::super) fn open_store(directory: &Path) -> Store<FjallStore> {
    FjallStore::builder(directory)
        .open()
        .expect("the ledger child opens its store")
        .into_store()
}

pub(super) async fn run_host(addr: &str, certs: &Path, launch: &LedgerHostLaunch) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(DeliveryGate::new(()));
    let host = parse_aid(HOST_AID);
    let identity = recording_identity(addr, certs, launch.generation, &observed);
    let app = App::new()
        .store(open_store(&launch.store))
        .test_identity(identity)
        .actor(RecipientLedger.namespace(ledger_namespace(
            parity_deployment(),
            RECIPIENT_FAMILY,
            &host,
        )))
        .actor(HostedLedgerReader(LedgerReader::default()).expose())
        .start()
        .await
        .expect("the ledger host starts");
    let recipient = app.entity::<RecipientLedger, _>(LEDGER_ID);
    RECIPIENT
        .set(recipient.clone())
        .expect("one recipient ledger per process");
    let _exposure = app
        .expose_outbox(
            RECIPIENT_FAMILY,
            LedgerResponder {
                recipient: recipient.clone(),
                observed: Arc::clone(&observed),
                gate: Arc::clone(&gate),
            },
        )
        .await
        .expect("the ledger host exposes its outbox");
    emit_peer_ready(app.remote_runtime_id(), HOST_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveHostCommand>(&mut lines).await {
        match command {
            LiveHostCommand::Report => {
                let _settled = gate.lock().await;
                drain_observed(&observed);
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::ReportLedger => {
                let ledger = recipient
                    .state()
                    .await
                    .expect("the ledger host reads its recipient ledger");
                emit(&CampaignLine::LedgerSettled(
                    ledger.settled.into_keys().collect(),
                ));
            }
            LiveHostCommand::RepublishDiscovery => {
                app.republish_discovery()
                    .await
                    .expect("the ledger host republishes discovery");
                emit(&CampaignLine::Synced);
            }
            other @ (LiveHostCommand::Revoke
            | LiveHostCommand::RestoreGrant
            | LiveHostCommand::SaturateMailbox(_)
            | LiveHostCommand::ReleaseGate
            | LiveHostCommand::Shutdown
            | LiveHostCommand::SetSchemaVersion(_)
            | LiveHostCommand::DrainReminders { .. }) => {
                panic!("the ledger host does not serve {other:?}")
            }
        }
    }
}

pub(super) const fn call_timeout(budget: CallBudget) -> Duration {
    match budget {
        CallBudget::Campaign => CAMPAIGN_CALL_TIMEOUT,
        CallBudget::Recovery => RECOVERY_CALL_TIMEOUT,
    }
}

async fn read_settled(
    reader: &RemoteRef<LedgerReader, ParityCallerIdentity>,
    call: CallId,
    budget: CallBudget,
) -> Result<Option<u64>, CallerOutcome> {
    reader
        .clone()
        .with_timeout(call_timeout(budget))
        .settled(call)
        .await
        .map_err(|error| classify_remote_call(Err(error)))
}

/// Read until the route answers; nothing was sent while the route is unknown, and a read never
/// mutates, so `Unreachable` and `Uncertain` retry within the phase bound.
pub(super) async fn warm_route<Value>(
    read: impl AsyncFn() -> Result<Value, CallerOutcome>,
) -> CampaignLine {
    let deadline = phase_deadline();
    loop {
        match read().await {
            Ok(_) => return CampaignLine::RouteWarm,
            Err(
                CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable)
                | CallerOutcome::Uncertain,
            ) if another_call_fits(deadline, CAMPAIGN_CALL_TIMEOUT) => sleep(POLL).await,
            Err(cold) => return CampaignLine::RouteCold(cold),
        }
    }
}

pub(super) async fn run_caller(addr: &str, certs: &Path, store: &Path) {
    let caller = parse_aid(CALLER_AID);
    let host = parse_aid(HOST_AID);
    let identity = caller_identity(addr, certs);
    let app = App::new()
        .store(open_store(store))
        .test_identity(identity)
        .actor(OriginLedger.namespace(ledger_namespace(
            parity_deployment(),
            ORIGIN_FAMILY,
            &caller,
        )))
        .start()
        .await
        .expect("the ledger caller starts");
    let origin = app.entity::<OriginLedger, _>(LEDGER_ID);
    let epoch = origin
        .activate()
        .await
        .expect("the origin writer activates");
    let outbox = Arc::new(app.outbox_for::<OriginLedger, _>());
    let transport = app
        .outbox_transport(HostResolver { host: host.clone() })
        .with_timeout(CAMPAIGN_CALL_TIMEOUT)
        .expect("a positive publication timeout");
    let relay = OutboxRelay::new(Arc::clone(&outbox), Arc::new(transport), relay_config());
    let reader = app.remote::<LedgerReader>(host);
    let scope = origin.outbox_scope();
    let recipient = recipient_scope(&parity_deployment());
    emit_peer_ready(app.remote_runtime_id(), CALLER_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveCallerCommand>(&mut lines).await {
        match command {
            LiveCallerCommand::CommitDurable(credit) => {
                commit_credit(&origin, credit, recipient.clone()).await;
                emit(&CampaignLine::DurableCommitted(credit.call));
            }
            LiveCallerCommand::DrainOutbox { now_ms } => {
                let now = OutboxTime::from_unix_millis(now_ms);
                let drained = drain_cycle(&relay, &outbox, &scope, epoch, now).await;
                emit(&CampaignLine::OutboxDrained(drained));
            }
            LiveCallerCommand::ReadSettled { call, budget } => {
                let read = read_settled(&reader, call, budget).await;
                emit(&CampaignLine::SettledRead(SettledRead { call, read }));
            }
            LiveCallerCommand::WarmRoute { .. } => {
                let read = async || read_settled(&reader, WARM_UP_CALL, CallBudget::Campaign).await;
                emit(&warm_route(read).await);
            }
            other @ (LiveCallerCommand::Call(_)
            | LiveCallerCommand::CallBatch(_)
            | LiveCallerCommand::CallDirect { .. }) => {
                panic!("the ledger caller does not serve {other:?}")
            }
        }
    }
}
