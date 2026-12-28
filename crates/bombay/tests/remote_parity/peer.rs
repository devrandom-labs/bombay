//! Isolated OS binary peer entrypoint (`remote_adapter::parity::zenoh_parity_peer`)
//! using strictly the public `App::test_identity` + `#[bombay::actor(remote)]` +
//! `RegisteredActor`/`RemoteActor` + `.expose()` + `app.remote::<A>(peer)` APIs over
//! real mutual-TLS Zenoh TCP sockets.

use core::fmt;
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::env::{self, VarError};
use std::io::{self, BufRead as _, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;

use behavior_actors::StopOnShutdown;
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol, User,
};
use bombay::ports::identity::{
    AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid,
    OperationPermission, PrincipalAid, ProtectionInput, RequestBinding, RouteCacheConfig, TenantId,
    VerificationContext, VerificationFailure, VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    CallOutput, ConfiguredIdentity, ConnectionEndpoints, CredentialSource, DispatchError, Exposed,
    InboundCall, MeshIdentity, Network, RemoteActor, RemoteCallError, RemoteCaller, RemoteProtocol,
    RemoteRef, RemoteRefusal, RemoteUncertainty,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{
    ActorFailureAssessment, ActorRef, ExternalActor, LocalCallError, LocalClient, MailAddr,
    MailboxCapacity, RegisteredActor, RetirementAssessment, RunningApp, StopHandle, TrySendError,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use super::scenario::{CallSettlement, ParityCase, RuntimeEpochTransition};

pub(super) const ENV_ROLE: &str = "BOMBAY_PARITY_ROLE";
pub(super) const ENV_CASE: &str = "BOMBAY_PARITY_CASE";
pub(super) const ENV_ADDR: &str = "BOMBAY_PARITY_ADDR";
pub(super) const ENV_CERTS: &str = "BOMBAY_PARITY_CERTS";
pub(super) const ENV_GENERATION: &str = "BOMBAY_PARITY_GENERATION";

pub(super) const READY_PREFIX: &str = "BOMBAY_PARITY_READY:";
pub(super) const EVENT_PREFIX: &str = "BOMBAY_PARITY_EVENT:";
pub(super) const REPORT_PREFIX: &str = "BOMBAY_PARITY_REPORT:";

pub(super) const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
pub(super) const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ADMIN_AID: &str = "DGFkbWluAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const FORGED_SECRET: u64 = SECRET ^ 1;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(600);
const READY_POLL: Duration = Duration::from_millis(15);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PeerRole {
    Caller,
    Host,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct PeerReady {
    pub(super) pid: u32,
    pub(super) role: PeerRole,
    pub(super) generation: u8,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct PeerEvent {
    pub(super) kind: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct PeerReport {
    pub(super) pid: u32,
    pub(super) settlements: Vec<CallSettlement>,
    pub(super) host_counter_after: u64,
    pub(super) sibling_counter_after: u64,
    pub(super) runtime_transition: RuntimeEpochTransition,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum HostCommand {
    AssertNotStopped,
    ReleaseGate,
    ReleaseAndShutdown,
    Shutdown,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CallerCommand {
    RunDirectCase,
    CacheAndIncrement { by: u64 },
    AwaitGen2AndVerifyStaleFenced { stale_by: u64, fresh_by: u64 },
    StopPhaseDenied,
    StopPhaseAuthorized,
    LostLinkStart { initial_by: u64, gated_by: u64 },
    LostLinkFinish { sibling_by: u64 },
    SaturateFour,
    VerifyGen2StaleFenced,
}

pub(super) fn emit_line<Payload: Serialize>(prefix: &str, payload: &Payload) {
    let encoded = serde_json::to_string(payload).expect("parity control payload serializes");
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "\n{prefix}{encoded}").expect("write parity control line");
    stdout.flush().expect("flush parity control line");
}

pub(super) fn spawn_stdin_lines() -> mpsc::Receiver<String> {
    let (tx, rx) = mpsc::channel(32);
    thread::spawn(move || {
        let stdin = io::stdin();
        for line in stdin.lock().lines() {
            let Ok(text) = line else {
                break;
            };
            if tx.blocking_send(text).is_err() {
                break;
            }
        }
    });
    rx
}

async fn read_command<Command: serde::de::DeserializeOwned>(
    lines: &mut mpsc::Receiver<String>,
) -> Command {
    let raw = timeout(BOUND, lines.recv())
        .await
        .expect("control command arrives within bound")
        .expect("orchestrator sent command before EOF");
    serde_json::from_str(&raw).expect("valid parity control command JSON")
}

pub(super) fn parse_aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

pub(super) fn parity_deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-parity")).expect("valid deployment")
}

pub(super) fn endpoints_for(certs: &Path, stem: &str, addr: &str) -> ConnectionEndpoints {
    ConnectionEndpoints {
        addresses: vec![addr.to_owned()],
        certificate: CredentialSource::File(certs.join(format!("{stem}-certificate.pem"))),
        private_key: CredentialSource::File(certs.join(format!("{stem}-private-key.pem"))),
    }
}

pub(super) fn roots_for(certs: &Path) -> CredentialSource {
    CredentialSource::File(certs.join("root-ca.pem"))
}

// ---------------------------------------------------------------------------
// Public MeshIdentity wrappers for host policy and caller proof mode
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub(super) enum HostPolicy {
    AllowAll,
    DenyPrimaryIncrement,
    StopRequiresAdmin,
}

pub(super) struct ParityHostIdentity {
    inner: SimulatedMeshIdentity,
    policy: HostPolicy,
    admin_principal: PrincipalAid,
}

impl MeshIdentity for ParityHostIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.inner.assurance()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.inner.verify(input).await
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        match self.policy {
            HostPolicy::AllowAll => Ok(()),
            HostPolicy::DenyPrimaryIncrement => {
                if request.scope.protocol.as_str() == "ParityCounter"
                    && request.scope.operation.name.as_str() == "increment"
                {
                    Err(AuthorizationDenial::Forbidden)
                } else {
                    Ok(())
                }
            }
            HostPolicy::StopRequiresAdmin => {
                if request.scope.operation.permission == OperationPermission::Stop
                    && request.caller.principal != self.admin_principal
                {
                    Err(AuthorizationDenial::Forbidden)
                } else {
                    Ok(())
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum ProofMode {
    Authentic = 0,
    Forged = 1,
    FrozenDiscovery = 2,
}

pub(super) struct ParityCallerIdentity {
    authentic: SimulatedMeshIdentity,
    forged: SimulatedMeshIdentity,
    mode: Arc<AtomicU8>,
    route_cache: RouteCacheConfig,
}

impl ParityCallerIdentity {
    pub(super) fn new(node: NodeAid, network: Network, mode: Arc<AtomicU8>) -> Self {
        let deployment = parity_deployment();
        let forged_network = Network::peer(None, None, CredentialSource::Base64(Box::from("")));
        Self {
            authentic: SimulatedMeshIdentity::new(
                node.clone(),
                deployment.clone(),
                network,
                SECRET,
            ),
            forged: SimulatedMeshIdentity::new(node, deployment, forged_network, FORGED_SECRET),
            mode,
            route_cache: RouteCacheConfig::standard(),
        }
    }

    pub(super) const fn with_max_route_ttl(mut self, max_ttl_millis: NonZeroU64) -> Self {
        self.route_cache.max_ttl_millis = max_ttl_millis;
        self
    }

    fn active_signer(&self) -> &SimulatedMeshIdentity {
        if self.mode.load(Ordering::Acquire) == ProofMode::Forged as u8 {
            &self.forged
        } else {
            &self.authentic
        }
    }
}

impl MeshIdentity for ParityCallerIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.authentic.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.authentic.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.authentic.tenant()
    }

    fn network(&self) -> &Network {
        self.authentic.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.authentic.assurance()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.active_signer().protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        if self.mode.load(Ordering::Acquire) == ProofMode::FrozenDiscovery as u8
            && matches!(
                input.context,
                VerificationContext::InboundAdvertisement { .. }
                    | VerificationContext::InboundWithdrawal { .. }
            )
        {
            return Err(VerificationFailure::Stale(None));
        }
        self.authentic.verify(input).await
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.route_cache
    }
}

// ---------------------------------------------------------------------------
// Public #[bombay::actor(remote)] actors for ordinary parity cases
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct ParityCounter {
    value: u64,
}

#[bombay::actor(remote)]
impl ParityCounter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value = self.value.saturating_add(by);
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct SiblingParityCounter {
    value: u64,
}

#[bombay::actor(remote)]
impl SiblingParityCounter {
    pub(super) fn increment(&mut self, by: u64) -> u64 {
        self.value = self.value.saturating_add(by);
        self.value
    }

    pub(super) const fn value(&self) -> u64 {
        self.value
    }
}

struct ManagedParityCounter {
    value: u64,
    stop_slot: Arc<OnceLock<StopHandle>>,
}

#[bombay::actor(remote)]
impl ManagedParityCounter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value = self.value.saturating_add(by);
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }

    #[bombay(permission = "stop")]
    fn trigger_stop(&mut self) -> u64 {
        let handle = self
            .stop_slot
            .get()
            .expect("stop handle installed before remote calls");
        handle.stop();
        self.value
    }
}

// ---------------------------------------------------------------------------
// Public RegisteredActor + RemoteActor raw #[bombay::actor] gated behavior
// (reused for non-blocking Cases 6 and 7)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct AdmittedToken;

#[derive(Clone, Copy, Debug)]
struct GateToken;

#[derive(Clone, Copy, Debug)]
struct GatedReply {
    call_id: u64,
    value: u64,
}

type AdmittedProtocol = MessageProtocol<MailAddr, AdmittedToken>;
type GateProtocol = MessageProtocol<MailAddr, GateToken>;
type GatedReplyProtocol = MessageProtocol<MailAddr, GatedReply>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HoldStopMode {
    StayRunning,
    StopAfterFirst,
}

enum GatedCall {
    Increment {
        call_id: u64,
        by: u64,
    },
    Hold {
        call_id: u64,
        by: u64,
        unread: Option<oneshot::Sender<LocalCallError>>,
    },
    Value {
        call_id: u64,
    },
}

struct GatedProgress {
    replies: Mutex<BTreeMap<u64, oneshot::Sender<u64>>>,
    next_call_id: AtomicU64,
    committed_value: AtomicU64,
    enqueued_tx: watch::Sender<usize>,
    enqueued_rx: watch::Receiver<usize>,
    dispatched_tx: watch::Sender<usize>,
    dispatched_rx: watch::Receiver<usize>,
    admitted_count: AtomicUsize,
    admitted_tx: watch::Sender<usize>,
    admitted_rx: watch::Receiver<usize>,
    unread_local: AtomicUsize,
    closed_local: AtomicUsize,
}

impl GatedProgress {
    fn new() -> Arc<Self> {
        let (enqueued_tx, enqueued_rx) = watch::channel(0_usize);
        let (dispatched_tx, dispatched_rx) = watch::channel(0_usize);
        let (admitted_tx, admitted_rx) = watch::channel(0_usize);
        Arc::new(Self {
            replies: Mutex::new(BTreeMap::new()),
            next_call_id: AtomicU64::new(10_000),
            committed_value: AtomicU64::new(0),
            enqueued_tx,
            enqueued_rx,
            dispatched_tx,
            dispatched_rx,
            admitted_count: AtomicUsize::new(0),
            admitted_tx,
            admitted_rx,
            unread_local: AtomicUsize::new(0),
            closed_local: AtomicUsize::new(0),
        })
    }

    fn allocate_local_call_id(&self) -> u64 {
        self.next_call_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_reply(&self, call_id: u64) -> oneshot::Receiver<u64> {
        let (tx, rx) = oneshot::channel();
        let mut map = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
        map.insert(call_id, tx);
        rx
    }

    fn deliver_reply(&self, reply: GatedReply) {
        self.committed_value.store(reply.value, Ordering::Release);
        let sender = {
            let mut map = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
            map.remove(&reply.call_id)
        };
        if let Some(tx) = sender {
            let _sent = tx.send(reply.value);
        }
    }

    fn record_dispatched(&self) {
        self.dispatched_tx.send_modify(|count| *count += 1);
    }

    fn record_enqueued(&self) {
        self.enqueued_tx.send_modify(|count| *count += 1);
    }

    fn record_admitted(&self) {
        let next = self.admitted_count.fetch_add(1, Ordering::AcqRel) + 1;
        let _sent = self.admitted_tx.send(next);
    }

    async fn wait_enqueued(&self, target: usize) {
        let mut rx = self.enqueued_rx.clone();
        while *rx.borrow() < target {
            rx.changed().await.expect("enqueued watch live");
        }
    }

    async fn wait_dispatched(&self, target: usize) {
        let mut rx = self.dispatched_rx.clone();
        while *rx.borrow() < target {
            rx.changed().await.expect("dispatched watch live");
        }
    }

    async fn wait_admitted(&self, target: usize) {
        let mut rx = self.admitted_rx.clone();
        while *rx.borrow() < target {
            rx.changed().await.expect("admitted watch live");
        }
    }
}

static PEER_PROGRESS: OnceLock<Arc<GatedProgress>> = OnceLock::new();

fn peer_progress() -> &'static Arc<GatedProgress> {
    PEER_PROGRESS.get_or_init(GatedProgress::new)
}

struct GatedCounterBehavior {
    value: u64,
    admitted: EstablishedRecipient<AdmittedProtocol>,
    gate: EstablishedRecipient<GateProtocol>,
    replies: EstablishedRecipient<GatedReplyProtocol>,
    mode: HoldStopMode,
}

#[bombay::actor(sends = {
    admitted: Vec<EstablishedDelivery<AdmittedProtocol>>,
    gate: Vec<EstablishedDelivery<GateProtocol>>,
    replies: Vec<EstablishedDelivery<GatedReplyProtocol>>,
})]
impl GatedCounterBehavior {
    fn receive(&mut self, call: GatedCall) -> BehaviorActed<Self> {
        match call {
            GatedCall::Increment { call_id, by } => {
                self.value = self.value.saturating_add(by);
                Ok(Actions::cont().send_replies(EstablishedDelivery::new(
                    self.replies.clone(),
                    GatedReply {
                        call_id,
                        value: self.value,
                    },
                )))
            }
            GatedCall::Hold {
                call_id,
                by,
                unread,
            } => {
                drop(unread);
                self.value = self.value.saturating_add(by);
                let base = match self.mode {
                    HoldStopMode::StayRunning => Actions::cont(),
                    HoldStopMode::StopAfterFirst => Actions::stop(),
                };
                Ok(base
                    .send_admitted(EstablishedDelivery::new(
                        self.admitted.clone(),
                        AdmittedToken,
                    ))
                    .send_gate(EstablishedDelivery::new(self.gate.clone(), GateToken))
                    .send_replies(EstablishedDelivery::new(
                        self.replies.clone(),
                        GatedReply {
                            call_id,
                            value: self.value,
                        },
                    )))
            }
            GatedCall::Value { call_id } => {
                Ok(Actions::cont().send_replies(EstablishedDelivery::new(
                    self.replies.clone(),
                    GatedReply {
                        call_id,
                        value: self.value,
                    },
                )))
            }
        }
    }
}

struct HostedGatedParity(GatedCounterBehavior);

impl RegisteredActor for HostedGatedParity {
    type Behavior = StopOnShutdown<GatedCounterBehavior>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.stop_on_shutdown()
    }

    fn settle_unread(unread: &mut Vec<User<MailAddr, GatedCall>>) {
        for envelope in unread {
            if let GatedCall::Hold { unread: slot, .. } = &mut envelope.message
                && let Some(tx) = slot.take()
            {
                let _sent = tx.send(LocalCallError::Unread);
            }
        }
    }
}

struct GatedParityClient<Id: MeshIdentity> {
    caller: RemoteCaller<Id>,
}

impl<Id: MeshIdentity> Clone for GatedParityClient<Id> {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
        }
    }
}

impl<Id: MeshIdentity> From<RemoteCaller<Id>> for GatedParityClient<Id> {
    fn from(caller: RemoteCaller<Id>) -> Self {
        Self { caller }
    }
}

impl<Id: MeshIdentity> AsRef<RemoteCaller<Id>> for GatedParityClient<Id> {
    fn as_ref(&self) -> &RemoteCaller<Id> {
        &self.caller
    }
}

impl<Id: MeshIdentity> fmt::Debug for GatedParityClient<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GatedParityClient")
            .field("caller", &self.caller)
            .finish()
    }
}

impl<Id: MeshIdentity> GatedParityClient<Id> {
    async fn increment(&self, by: u64) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("increment", by).await
    }

    async fn hold(&self, call_id: u64, by: u64) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("hold", (call_id, by)).await
    }

    async fn value(&self) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("value", ()).await
    }
}

async fn dispatch_gated_hold(
    actor: &ActorRef<HostedGatedParity>,
    call: InboundCall,
) -> Result<CallOutput, DispatchError> {
    let (call_id, by): (u64, u64) = call.arguments().map_err(DispatchError::Arguments)?;
    let progress = peer_progress();
    let mut reply_rx = progress.register_reply(call_id);
    let (unread_tx, unread_rx) = oneshot::channel();
    progress.record_dispatched();
    if let Err(local_err) = calls::local(actor)
        .send(GatedCall::Hold {
            call_id,
            by,
            unread: Some(unread_tx),
        })
        .await
    {
        if matches!(local_err, LocalCallError::Closed) {
            progress.closed_local.fetch_add(1, Ordering::Release);
        }
        return Err(DispatchError::Local(local_err));
    }
    progress.record_enqueued();
    let value = tokio::select! {
        answered = &mut reply_rx => {
            answered
                .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?
        }
        unsettled = unread_rx => {
            match unsettled {
                Ok(local_err) => {
                    if matches!(local_err, LocalCallError::Unread) {
                        progress.unread_local.fetch_add(1, Ordering::Release);
                    }
                    return Err(DispatchError::Local(local_err));
                }
                Err(_read_by_actor) => {
                    reply_rx
                        .await
                        .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?
                }
            }
        }
    };
    CallOutput::encode(&value).map_err(DispatchError::Output)
}

impl RemoteProtocol for HostedGatedParity {
    const PROTOCOL: &'static str = "HostedGatedParity";
    type RemoteClient<Id: MeshIdentity> = GatedParityClient<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        match method {
            "increment" | "hold" | "value" => Some(OperationPermission::Send),
            _ => None,
        }
    }
}

impl RemoteActor for HostedGatedParity {
    async fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        match call.method() {
            "increment" => {
                let by: u64 = call.arguments().map_err(DispatchError::Arguments)?;
                let progress = peer_progress();
                let call_id = progress.allocate_local_call_id();
                let rx = progress.register_reply(call_id);
                calls::local(actor)
                    .send(GatedCall::Increment { call_id, by })
                    .await?;
                let value = rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&value).map_err(DispatchError::Output)
            }
            "hold" => dispatch_gated_hold(actor, call).await,
            "value" => {
                let progress = peer_progress();
                let call_id = progress.allocate_local_call_id();
                let rx = progress.register_reply(call_id);
                calls::local(actor)
                    .send(GatedCall::Value { call_id })
                    .await?;
                let value = rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&value).map_err(DispatchError::Output)
            }
            other => Err(DispatchError::UnknownMethod(other.into())),
        }
    }
}

// ---------------------------------------------------------------------------
// Settlement classification & readiness polling
// ---------------------------------------------------------------------------

fn classify_outcome<Err: std::error::Error + 'static>(
    result: Result<u64, RemoteCallError<Err>>,
) -> CallSettlement {
    match result {
        Ok(value) => CallSettlement::Completed(value),
        Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden)) => CallSettlement::Denied,
        Err(RemoteCallError::Refused(_)) => CallSettlement::RefusedPreSend,
        Err(RemoteCallError::Uncertain(_)) => CallSettlement::Uncertain,
        Err(other) => panic!("unexpected remote call error in parity peer: {other:?}"),
    }
}

async fn await_counter_ready<Id: MeshIdentity>(client: &RemoteRef<ParityCounter, Id>) {
    timeout(BOUND, async {
        loop {
            match client.value().await {
                Ok(0) => return,
                Ok(other) => panic!("expected fresh counter 0 at startup, got {other}"),
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected counter readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("ParityCounter route becomes ready");
}

async fn await_sibling_ready<Id: MeshIdentity>(client: &RemoteRef<SiblingParityCounter, Id>) {
    timeout(BOUND, async {
        loop {
            match client.value().await {
                Ok(0) => return,
                Ok(other) => panic!("expected fresh sibling 0 at startup, got {other}"),
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected sibling readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("SiblingParityCounter route becomes ready");
}

async fn await_managed_ready<Id: MeshIdentity>(client: &RemoteRef<ManagedParityCounter, Id>) {
    timeout(BOUND, async {
        loop {
            match client.value().await {
                Ok(0) => return,
                Ok(other) => panic!("expected fresh managed counter 0 at startup, got {other}"),
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected managed readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("ManagedParityCounter route becomes ready");
}

async fn await_gated_ready<Id: MeshIdentity>(client: &RemoteRef<HostedGatedParity, Id>) {
    timeout(BOUND, async {
        loop {
            match client.value().await {
                Ok(0) => return,
                Ok(other) => panic!("expected fresh gated counter 0 at startup, got {other}"),
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected gated readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("HostedGatedParity route becomes ready");
}

async fn start_caller_router_with_retry(
    addr: &str,
    certs: &Path,
    mode: Arc<AtomicU8>,
) -> RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>> {
    let mut attempt = 0_u8;
    loop {
        let network = Network::router(endpoints_for(certs, "router", addr), None, roots_for(certs));
        let identity = ParityCallerIdentity::new(parse_aid(CALLER_AID), network, Arc::clone(&mode));
        match App::new().test_identity(identity).start().await {
            Ok(app) => return app,
            Err(error) => {
                attempt = attempt.saturating_add(1);
                assert!(
                    attempt < 25,
                    "caller router failed to bind {addr} after retries: {error}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

pub(super) fn host_identity(addr: &str, certs: &Path, policy: HostPolicy) -> ParityHostIdentity {
    let network = Network::client(endpoints_for(certs, "recipient", addr), roots_for(certs));
    ParityHostIdentity {
        inner: SimulatedMeshIdentity::new(
            parse_aid(HOST_AID),
            parity_deployment(),
            network,
            SECRET,
        ),
        policy,
        admin_principal: ADMIN_AID.parse().expect("valid admin principal"),
    }
}

// ---------------------------------------------------------------------------
// Entrypoint dispatched from #[ignore] zenoh_parity_peer
// ---------------------------------------------------------------------------

pub(super) async fn run_from_env() {
    let role_raw = match env::var(ENV_ROLE) {
        Ok(value) => value,
        Err(VarError::NotPresent) => return,
        Err(VarError::NotUnicode(raw)) => {
            panic!("non-UTF8 {ENV_ROLE}: {}", raw.display());
        }
    };
    let role = match role_raw.as_str() {
        "caller" => PeerRole::Caller,
        "host" => PeerRole::Host,
        other => panic!("unrecognized {ENV_ROLE}: {other}"),
    };
    let case_raw = env::var(ENV_CASE).expect("BOMBAY_PARITY_CASE set");
    let case: ParityCase = serde_json::from_str(&case_raw).expect("valid ParityCase JSON");
    let addr = env::var(ENV_ADDR).expect("BOMBAY_PARITY_ADDR set");
    let certs = PathBuf::from(env::var(ENV_CERTS).expect("BOMBAY_PARITY_CERTS set"));
    let generation: u8 = env::var(ENV_GENERATION).ok().map_or(1, |raw| {
        raw.parse().expect("numeric BOMBAY_PARITY_GENERATION")
    });

    match role {
        PeerRole::Host => run_host(case, &addr, &certs, generation).await,
        PeerRole::Caller => run_caller(case, &addr, &certs).await,
    }
}

// ---------------------------------------------------------------------------
// Host peer implementations
// ---------------------------------------------------------------------------

async fn run_host(case: ParityCase, addr: &str, certs: &Path, generation: u8) {
    match case {
        ParityCase::AuthorizedRoundTrip
        | ParityCase::ForgedProofYieldsUncertainAndNoMutation
        | ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic => {
            run_standard_host(addr, certs, generation, HostPolicy::AllowAll).await;
        }
        ParityCase::AuthenticatedDenialPreservesState => {
            run_standard_host(addr, certs, generation, HostPolicy::DenyPrimaryIncrement).await;
        }
        ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress => {
            run_stop_host(addr, certs, generation).await;
        }
        ParityCase::LostLinkYieldsUncertainAndPreservesCustody => {
            run_lost_link_host(addr, certs, generation).await;
        }
        ParityCase::SaturatedShutdownAndStaleReplayIsolation => {
            run_saturated_host(addr, certs, generation).await;
        }
    }
}

async fn run_standard_host(addr: &str, certs: &Path, generation: u8, policy: HostPolicy) {
    let app = App::new()
        .test_identity(host_identity(addr, certs, policy))
        .actor(ParityCounter::default().expose())
        .actor(SiblingParityCounter::default().expose())
        .start()
        .await
        .expect("standard parity host starts");
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Host,
            generation,
        },
    );
    let mut lines = spawn_stdin_lines();
    let command: HostCommand = read_command(&mut lines).await;
    assert_eq!(command, HostCommand::Shutdown);
    let primary = app
        .actor::<ParityCounter, _>()
        .value()
        .await
        .expect("read local counter");
    let sibling = app
        .actor::<SiblingParityCounter, _>()
        .value()
        .await
        .expect("read local sibling");
    let report = app
        .shutdown_with_report()
        .await
        .expect("standard host shuts down cleanly");
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements: Vec::new(),
            host_counter_after: primary,
            sibling_counter_after: sibling,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
    );
}

async fn run_stop_host(addr: &str, certs: &Path, generation: u8) {
    let stop_slot = Arc::new(OnceLock::new());
    let app = App::new()
        .test_identity(host_identity(addr, certs, HostPolicy::StopRequiresAdmin))
        .actor(
            ManagedParityCounter {
                value: 0,
                stop_slot: Arc::clone(&stop_slot),
            }
            .expose(),
        )
        .actor(SiblingParityCounter::default().expose())
        .start()
        .await
        .expect("stop parity host starts");
    stop_slot
        .set(app.stop_handle())
        .expect("stop handle set once");
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Host,
            generation,
        },
    );
    let mut lines = spawn_stdin_lines();
    let check_cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(check_cmd, HostCommand::AssertNotStopped);
    let early_stop = timeout(Duration::from_millis(120), app.stopped()).await;
    assert!(
        early_stop.is_err(),
        "denied Stop must not trigger host StopHandle"
    );
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "still_running".to_owned(),
        },
    );
    let shutdown_cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(shutdown_cmd, HostCommand::Shutdown);
    timeout(Duration::from_secs(2), app.stopped())
        .await
        .expect("authorized Stop triggered host StopHandle");
    let primary = app
        .actor::<ManagedParityCounter, _>()
        .value()
        .await
        .expect("read local managed counter");
    let sibling = app
        .actor::<SiblingParityCounter, _>()
        .value()
        .await
        .expect("read local sibling counter");
    let report = app
        .shutdown_with_report()
        .await
        .expect("stop host shuts down cleanly");
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements: Vec::new(),
            host_counter_after: primary,
            sibling_counter_after: sibling,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
    );
}

type GatedHostActors = (
    Exposed<SiblingParityCounter>,
    (Exposed<HostedGatedParity>, ()),
);
type GatedHostApp = RunningApp<GatedHostActors, (), ConfiguredIdentity<ParityHostIdentity>>;

struct GatedHostSetup {
    app: GatedHostApp,
    gate: ExternalActor<GateProtocol>,
    prefilled: usize,
    admitted_router: tokio::task::JoinHandle<()>,
    reply_router: tokio::task::JoinHandle<()>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GatePrefill {
    Open,
    Prefilled,
}

async fn start_gated_host_with_sibling(
    addr: &str,
    certs: &Path,
    capacity: Option<MailboxCapacity>,
    mode: HoldStopMode,
    prefill: GatePrefill,
) -> GatedHostSetup {
    let mut builder = App::new();
    if let Some(cap) = capacity {
        builder = builder.mailbox_capacity(cap);
    }
    let builder = builder.test_identity(host_identity(addr, certs, HostPolicy::AllowAll));
    let mut admitted_ext = builder
        .external::<AdmittedProtocol>()
        .expect("admitted external actor");
    let admitted_recipient = admitted_ext.recipient();
    let admitted_progress = Arc::clone(peer_progress());
    let admitted_router = tokio::spawn(async move {
        while let Some(envelope) = admitted_ext.receive().await {
            let AdmittedToken = envelope.message;
            admitted_progress.record_admitted();
        }
    });
    let gate = builder
        .external::<GateProtocol>()
        .expect("gate external actor");
    let gate_recipient = gate.recipient();
    let mut prefilled = 0_usize;
    if prefill == GatePrefill::Prefilled {
        while gate.try_send(&gate_recipient, GateToken).is_ok() {
            prefilled += 1;
        }
        assert!(matches!(
            gate.try_send(&gate_recipient, GateToken),
            Err(TrySendError::Full(_))
        ));
    }
    let mut replies_ext = builder
        .external::<GatedReplyProtocol>()
        .expect("reply external actor");
    let reply_recipient = replies_ext.recipient();
    let progress = Arc::clone(peer_progress());
    let reply_router = tokio::spawn(async move {
        while let Some(envelope) = replies_ext.receive().await {
            progress.deliver_reply(envelope.message);
        }
    });
    let app = builder
        .actor(
            HostedGatedParity(GatedCounterBehavior {
                value: 0,
                admitted: admitted_recipient,
                gate: gate_recipient,
                replies: reply_recipient,
                mode,
            })
            .expose(),
        )
        .actor(SiblingParityCounter::default().expose())
        .start()
        .await
        .expect("gated host starts");
    GatedHostSetup {
        app,
        gate,
        prefilled,
        admitted_router,
        reply_router,
    }
}

async fn read_gated_value(actor: &ActorRef<HostedGatedParity>) -> u64 {
    let progress = peer_progress();
    let call_id = progress.allocate_local_call_id();
    let rx = progress.register_reply(call_id);
    calls::local(actor)
        .send(GatedCall::Value { call_id })
        .await
        .expect("send local gated value");
    rx.await.expect("receive local gated value")
}

async fn run_lost_link_host(addr: &str, certs: &Path, generation: u8) {
    let mut setup = start_gated_host_with_sibling(
        addr,
        certs,
        None,
        HoldStopMode::StayRunning,
        GatePrefill::Prefilled,
    )
    .await;
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Host,
            generation,
        },
    );
    timeout(BOUND, peer_progress().wait_admitted(1))
        .await
        .expect("gated call enters host custody");
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "admitted".to_owned(),
        },
    );
    let mut lines = spawn_stdin_lines();
    let release_cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(release_cmd, HostCommand::ReleaseGate);
    for _ in 0..=setup.prefilled {
        let GateToken = setup
            .gate
            .receive()
            .await
            .expect("drain gate token")
            .message;
    }
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "gate_released".to_owned(),
        },
    );
    let shutdown_cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(shutdown_cmd, HostCommand::Shutdown);
    let primary = read_gated_value(&setup.app.actor::<HostedGatedParity, _>()).await;
    let sibling = setup
        .app
        .actor::<SiblingParityCounter, _>()
        .value()
        .await
        .expect("read local sibling");
    let report = setup
        .app
        .shutdown_with_report()
        .await
        .expect("lost-link host shuts down cleanly");
    setup.admitted_router.abort();
    setup.reply_router.abort();
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements: Vec::new(),
            host_counter_after: primary,
            sibling_counter_after: sibling,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
    );
}

async fn run_saturated_host(addr: &str, certs: &Path, generation: u8) {
    if generation == 1 {
        run_saturated_host_gen1(addr, certs, generation).await;
    } else {
        run_saturated_host_gen2(addr, certs, generation).await;
    }
}

fn verify_saturated_gen1_report(report: &ShutdownReport, progress: &GatedProgress) -> u64 {
    let gated_report = report
        .actors()
        .iter()
        .find(|actor| actor.unread_count() == 2)
        .expect("saturated gated actor reports exactly 2 unread messages");
    assert_eq!(
        gated_report.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        gated_report.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    assert_eq!(progress.unread_local.load(Ordering::Acquire), 2);
    assert_eq!(progress.closed_local.load(Ordering::Acquire), 1);
    assert_eq!(progress.admitted_count.load(Ordering::Acquire), 1);
    progress.committed_value.load(Ordering::Acquire)
}

async fn run_saturated_host_gen1(addr: &str, certs: &Path, generation: u8) {
    let capacity = MailboxCapacity::new(1).expect("positive mailbox capacity");
    let mut setup = start_gated_host_with_sibling(
        addr,
        certs,
        Some(capacity),
        HoldStopMode::StopAfterFirst,
        GatePrefill::Prefilled,
    )
    .await;
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Host,
            generation,
        },
    );
    let progress = peer_progress();
    timeout(BOUND, async {
        progress.wait_enqueued(3).await;
        progress.wait_dispatched(4).await;
    })
    .await
    .expect("mailbox saturates with 4 concurrent calls");
    sleep(Duration::from_millis(50)).await;
    assert_eq!(*progress.enqueued_rx.borrow(), 3);
    assert_eq!(*progress.dispatched_rx.borrow(), 4);
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "saturated".to_owned(),
        },
    );
    let mut lines = spawn_stdin_lines();
    let cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(cmd, HostCommand::ReleaseAndShutdown);
    let shutdown_task = tokio::spawn(setup.app.shutdown_with_report());
    for _ in 0..=setup.prefilled {
        let GateToken = setup
            .gate
            .receive()
            .await
            .expect("drain C-04 gate token")
            .message;
    }
    let report = shutdown_task
        .await
        .expect("gen-1 shutdown joins")
        .expect("gen-1 shuts down cleanly");
    setup.admitted_router.abort();
    setup.reply_router.abort();
    let observed_committed = verify_saturated_gen1_report(&report, progress);
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements: Vec::new(),
            host_counter_after: observed_committed,
            sibling_counter_after: 0,
            runtime_transition: RuntimeEpochTransition::Stable,
        },
    );
}

async fn run_saturated_host_gen2(addr: &str, certs: &Path, generation: u8) {
    let setup = start_gated_host_with_sibling(
        addr,
        certs,
        None,
        HoldStopMode::StayRunning,
        GatePrefill::Open,
    )
    .await;
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Host,
            generation,
        },
    );
    let mut lines = spawn_stdin_lines();
    let cmd: HostCommand = read_command(&mut lines).await;
    assert_eq!(cmd, HostCommand::Shutdown);
    let primary = read_gated_value(&setup.app.actor::<HostedGatedParity, _>()).await;
    let sibling = setup
        .app
        .actor::<SiblingParityCounter, _>()
        .value()
        .await
        .expect("read gen-2 sibling");
    let report = setup
        .app
        .shutdown_with_report()
        .await
        .expect("gen-2 host shuts down cleanly");
    setup.admitted_router.abort();
    setup.reply_router.abort();
    assert_eq!(
        report.assessment().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        report.assessment().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements: Vec::new(),
            host_counter_after: primary,
            sibling_counter_after: sibling,
            runtime_transition: RuntimeEpochTransition::Advanced,
        },
    );
}

// ---------------------------------------------------------------------------
// Caller peer implementations
// ---------------------------------------------------------------------------

async fn dispatch_caller_case(
    case: ParityCase,
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    mode: &Arc<AtomicU8>,
    addr: &str,
    certs: &Path,
    lines: &mut mpsc::Receiver<String>,
) -> (Vec<CallSettlement>, RuntimeEpochTransition) {
    match case {
        ParityCase::AuthorizedRoundTrip
        | ParityCase::AuthenticatedDenialPreservesState
        | ParityCase::ForgedProofYieldsUncertainAndNoMutation => {
            let cmd: CallerCommand = read_command(lines).await;
            assert_eq!(cmd, CallerCommand::RunDirectCase);
            let settlements = match case {
                ParityCase::AuthorizedRoundTrip => caller_authorized_round_trip(caller).await,
                ParityCase::AuthenticatedDenialPreservesState => {
                    caller_authenticated_denial(caller).await
                }
                ParityCase::ForgedProofYieldsUncertainAndNoMutation => {
                    caller_forged_proof(caller, mode).await
                }
                _ => Vec::new(),
            };
            (settlements, RuntimeEpochTransition::Stable)
        }
        ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic => (
            caller_volatile_restart(caller, addr, certs, lines).await,
            RuntimeEpochTransition::Advanced,
        ),
        ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress => (
            caller_authorized_stop(caller, addr, certs, lines).await,
            RuntimeEpochTransition::Stable,
        ),
        ParityCase::LostLinkYieldsUncertainAndPreservesCustody => (
            caller_lost_link(caller, lines).await,
            RuntimeEpochTransition::Stable,
        ),
        ParityCase::SaturatedShutdownAndStaleReplayIsolation => (
            caller_saturated_shutdown(caller, addr, certs, lines).await,
            RuntimeEpochTransition::Advanced,
        ),
    }
}

async fn run_caller(case: ParityCase, addr: &str, certs: &Path) {
    let mode = Arc::new(AtomicU8::new(ProofMode::Authentic as u8));
    let caller = start_caller_router_with_retry(addr, certs, Arc::clone(&mode)).await;
    emit_line(
        READY_PREFIX,
        &PeerReady {
            pid: std::process::id(),
            role: PeerRole::Caller,
            generation: 1,
        },
    );
    let mut lines = spawn_stdin_lines();
    let (settlements, transition) =
        dispatch_caller_case(case, &caller, &mode, addr, certs, &mut lines).await;
    caller
        .shutdown()
        .await
        .expect("caller router shuts down cleanly");
    emit_line(
        REPORT_PREFIX,
        &PeerReport {
            pid: std::process::id(),
            settlements,
            host_counter_after: 0,
            sibling_counter_after: 0,
            runtime_transition: transition,
        },
    );
}

async fn caller_authorized_round_trip(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
) -> Vec<CallSettlement> {
    let counter = caller.remote::<ParityCounter>(parse_aid(HOST_AID));
    let sibling = caller.remote::<SiblingParityCounter>(parse_aid(HOST_AID));
    await_counter_ready(&counter).await;
    await_sibling_ready(&sibling).await;
    let s1 = classify_outcome(counter.increment(3).await);
    let s2 = classify_outcome(counter.increment(4).await);
    let s3 = classify_outcome(sibling.increment(2).await);
    vec![s1, s2, s3]
}

async fn caller_authenticated_denial(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
) -> Vec<CallSettlement> {
    let counter = caller.remote::<ParityCounter>(parse_aid(HOST_AID));
    let sibling = caller.remote::<SiblingParityCounter>(parse_aid(HOST_AID));
    await_counter_ready(&counter).await;
    await_sibling_ready(&sibling).await;
    let s1 = classify_outcome(counter.increment(10).await);
    let s2 = classify_outcome(sibling.increment(5).await);
    vec![s1, s2]
}

async fn caller_forged_proof(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    mode: &Arc<AtomicU8>,
) -> Vec<CallSettlement> {
    let counter = caller.remote::<ParityCounter>(parse_aid(HOST_AID));
    await_counter_ready(&counter).await;
    let forged_ref = counter.clone().with_timeout(SHORT_TIMEOUT);
    mode.store(ProofMode::Forged as u8, Ordering::Release);
    let s1 = classify_outcome(forged_ref.increment(9).await);
    mode.store(ProofMode::Authentic as u8, Ordering::Release);
    let s2 = classify_outcome(counter.increment(1).await);
    vec![s1, s2]
}

async fn start_stale_caller(
    addr: &str,
    certs: &Path,
) -> (
    RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    Arc<AtomicU8>,
) {
    let stale_mode = Arc::new(AtomicU8::new(ProofMode::Authentic as u8));
    let network = Network::client(endpoints_for(certs, "caller", addr), roots_for(certs));
    let identity =
        ParityCallerIdentity::new(parse_aid(ADMIN_AID), network, Arc::clone(&stale_mode));
    let app = App::new()
        .test_identity(identity)
        .start()
        .await
        .expect("stale caller starts");
    (app, stale_mode)
}

async fn caller_volatile_restart(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    addr: &str,
    certs: &Path,
    lines: &mut mpsc::Receiver<String>,
) -> Vec<CallSettlement> {
    let first_cmd: CallerCommand = read_command(lines).await;
    let CallerCommand::CacheAndIncrement { by } = first_cmd else {
        panic!("expected CacheAndIncrement, got {first_cmd:?}");
    };
    let (stale_caller, stale_mode) = start_stale_caller(addr, certs).await;
    let live_ref = caller.remote::<ParityCounter>(parse_aid(HOST_AID));
    let stale_ref = stale_caller
        .remote::<ParityCounter>(parse_aid(HOST_AID))
        .with_timeout(SHORT_TIMEOUT);
    await_counter_ready(&live_ref).await;
    await_counter_ready(&stale_ref).await;
    stale_mode.store(ProofMode::FrozenDiscovery as u8, Ordering::Release);
    let s1 = classify_outcome(live_ref.increment(by).await);
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "step_done".to_owned(),
        },
    );
    let second_cmd: CallerCommand = read_command(lines).await;
    let CallerCommand::AwaitGen2AndVerifyStaleFenced { stale_by, fresh_by } = second_cmd else {
        panic!("expected AwaitGen2AndVerifyStaleFenced, got {second_cmd:?}");
    };
    let fresh_ref = caller.remote::<ParityCounter>(parse_aid(HOST_AID));
    await_counter_ready(&fresh_ref).await;
    let s2 = classify_outcome(stale_ref.increment(stale_by).await);
    let s3 = classify_outcome(fresh_ref.increment(fresh_by).await);
    stale_caller
        .shutdown()
        .await
        .expect("stale caller shuts down cleanly");
    vec![s1, s2, s3]
}

async fn caller_authorized_stop(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    addr: &str,
    certs: &Path,
    lines: &mut mpsc::Receiver<String>,
) -> Vec<CallSettlement> {
    let admin_app = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            parse_aid(ADMIN_AID),
            parity_deployment(),
            Network::client(endpoints_for(certs, "caller", addr), roots_for(certs)),
            SECRET,
        ))
        .start()
        .await
        .expect("admin caller starts");
    let denied_cmd: CallerCommand = read_command(lines).await;
    assert_eq!(denied_cmd, CallerCommand::StopPhaseDenied);
    let denied_managed = caller.remote::<ManagedParityCounter>(parse_aid(HOST_AID));
    let admin_managed = admin_app.remote::<ManagedParityCounter>(parse_aid(HOST_AID));
    let sibling = caller.remote::<SiblingParityCounter>(parse_aid(HOST_AID));
    await_managed_ready(&denied_managed).await;
    await_managed_ready(&admin_managed).await;
    await_sibling_ready(&sibling).await;
    let s1 = classify_outcome(denied_managed.increment(3).await);
    let s2 = classify_outcome(denied_managed.trigger_stop().await);
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "denied_stop_done".to_owned(),
        },
    );
    let auth_cmd: CallerCommand = read_command(lines).await;
    assert_eq!(auth_cmd, CallerCommand::StopPhaseAuthorized);
    let s3 = classify_outcome(admin_managed.trigger_stop().await);
    let s4 = classify_outcome(sibling.increment(5).await);
    admin_app
        .shutdown()
        .await
        .expect("admin caller shuts down cleanly");
    vec![s1, s2, s3, s4]
}

async fn caller_lost_link(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    lines: &mut mpsc::Receiver<String>,
) -> Vec<CallSettlement> {
    let start_cmd: CallerCommand = read_command(lines).await;
    let CallerCommand::LostLinkStart {
        initial_by,
        gated_by,
    } = start_cmd
    else {
        panic!("expected LostLinkStart, got {start_cmd:?}");
    };
    let gated = caller.remote::<HostedGatedParity>(parse_aid(HOST_AID));
    let sibling = caller.remote::<SiblingParityCounter>(parse_aid(HOST_AID));
    await_gated_ready(&gated).await;
    await_sibling_ready(&sibling).await;
    let s1 = classify_outcome(gated.increment(initial_by).await);
    let short_gated = gated.clone().with_timeout(SHORT_TIMEOUT);
    let s2 = classify_outcome(short_gated.hold(1, gated_by).await);
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "uncertain_observed".to_owned(),
        },
    );
    let finish_cmd: CallerCommand = read_command(lines).await;
    let CallerCommand::LostLinkFinish { sibling_by } = finish_cmd else {
        panic!("expected LostLinkFinish, got {finish_cmd:?}");
    };
    let s3 = classify_outcome(sibling.increment(sibling_by).await);
    vec![s1, s2, s3]
}

async fn caller_saturated_shutdown(
    caller: &RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>,
    addr: &str,
    certs: &Path,
    lines: &mut mpsc::Receiver<String>,
) -> Vec<CallSettlement> {
    let sat_cmd: CallerCommand = read_command(lines).await;
    assert_eq!(sat_cmd, CallerCommand::SaturateFour);
    let (stale_caller, stale_mode) = start_stale_caller(addr, certs).await;
    let live_ref = caller
        .remote::<HostedGatedParity>(parse_aid(HOST_AID))
        .with_timeout(Duration::from_secs(10));
    await_gated_ready(&live_ref).await;
    let stale_ref = stale_caller
        .remote::<HostedGatedParity>(parse_aid(HOST_AID))
        .with_timeout(SHORT_TIMEOUT);
    await_gated_ready(&stale_ref).await;
    stale_mode.store(ProofMode::FrozenDiscovery as u8, Ordering::Release);

    let mut in_flight = JoinSet::new();
    for call_id in 1_u64..=4 {
        let client = live_ref.clone();
        in_flight.spawn(async move { client.hold(call_id, 1).await });
    }
    let mut settlements = Vec::with_capacity(6);
    while let Some(joined) = in_flight.join_next().await {
        let outcome = joined.expect("saturated call task joins");
        settlements.push(classify_outcome(outcome));
    }
    settlements.sort();
    emit_line(
        EVENT_PREFIX,
        &PeerEvent {
            kind: "saturated_settled".to_owned(),
        },
    );
    let gen2_cmd: CallerCommand = read_command(lines).await;
    assert_eq!(gen2_cmd, CallerCommand::VerifyGen2StaleFenced);
    let fresh_ref = caller.remote::<HostedGatedParity>(parse_aid(HOST_AID));
    await_gated_ready(&fresh_ref).await;
    let stale_outcome = classify_outcome(stale_ref.hold(99, 50).await);
    let fresh_value = classify_outcome(fresh_ref.value().await);
    stale_caller
        .shutdown()
        .await
        .expect("stale caller shuts down cleanly");
    settlements.push(stale_outcome);
    settlements.push(fresh_value);
    settlements
}
