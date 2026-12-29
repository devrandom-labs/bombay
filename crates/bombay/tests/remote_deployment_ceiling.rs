//! Whole-deployment memory ceiling (`R14`, `NET-07`, `NET-08`): one hosting `App`
//! with exposed `RemoteActor`s and calling `App`s with `RemoteRef`s over real
//! mTLS, sized from every configured limit, verified at `capacity` and
//! `capacity + 1`, held simultaneously under mailbox backpressure, unconsumed
//! replies, and retiring TLS links, and bounded to a `dhat` + `/dev/fd` baseline.
#![cfg(feature = "remote")]

#[path = "network_support/baseline.rs"]
mod baseline;
mod network_support;

use baseline::{QUIESCENCE_POLL, Schedule, batches, isolated_baseline};
use behavior_actors::StopOnShutdown;
use bombay::actors::ActorExt;
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol,
};
use bombay::ports::identity::{
    AuthorizationDenial, DeploymentId, EvidenceClaims, IdentityAssurance, NodeAid,
    OperationPermission, ProofSubject, ProtectionInput, RequestBinding, TenantId,
    VerificationContext, VerificationFailure, VerificationInput,
};
use bombay::remote::{
    AidSignatureRefusal, CallOutput, DEFAULT_MESH_WIRE_LIMITS, DispatchError, InboundCall,
    MeshIdentity, MeshStartupError, Network, NetworkLayout, RemoteActor, RemoteCallError,
    RemoteCallOptions, RemoteCaller, RemoteProtocol, RemoteRef, RemoteRefusal, RemoteUncertainty,
    TransportBindingProof, TransportStartupError, json,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{
    ActorRef, App, ExternalActor, LocalCallError, LocalClient, MailAddr, MailboxCapacity,
    RegisteredActor, RunningApp, StartupError, TrySendError, calls,
};
use bytes::Bytes;
use core::fmt;
use core::future::Future;
use core::mem::size_of;
use core::num::NonZeroUsize;
use core::time::Duration;
use network_support::network::endpoints;
use network_support::network::{client_layout, reserve_listener};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use thiserror::Error;
use tokio::sync::{oneshot, watch};
use tokio::task::{self, JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};

#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

const HOST: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_A: &str = "DGNhbGxlci1hAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_B: &str = "DGNhbGxlci1iAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_C: &str = "DGNhbGxlci1jAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER_D: &str = "DGNhbGxlci1kAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;

/// Mirrors `crates/bombay/src/remote/mesh.rs::IN_FLIGHT`.
const HOST_ROUTE_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(64).expect("positive route limit");
const BOUND: NonZeroUsize = NonZeroUsize::new(2).expect("positive test bound");
const OTHER: NonZeroUsize = NonZeroUsize::new(6).expect("positive non-binding limit");
const HOST_IN_FLIGHT_CALLING_QUERIES: NonZeroUsize =
    NonZeroUsize::new(128).expect("positive query bound");
const WIRE_INPUT_BOUND: NonZeroUsize = NonZeroUsize::new(1_024).expect("positive input bound");
const MAILBOX_SLOTS: NonZeroUsize = NonZeroUsize::new(2).expect("positive mailbox capacity");
const GATED_CALLS_COUNT: usize = 4;
const UNCONSUMED_REPLIES_COUNT: usize = 2;
const CALL_TIMEOUT: Duration = Duration::from_secs(20);
const FAST_SETTLE_BOUND: Duration = Duration::from_secs(5);
/// Upper bound on per-task warm-up permit-release retries (`20ms`..`500ms` backoff),
/// keeping retries structurally well inside the 64-bit per-caller `ReplayWindow`.
const MAX_WARMUP_RETRIES: usize = 8;
const MAX_WARMUP_BACKOFF: Duration = Duration::from_millis(500);
const LINK_RECOVERY_DEADLINE: Duration = Duration::from_secs(5);
const SCENARIO_DEADLINE: Duration = Duration::from_secs(30);
const QUIESCENCE_DEADLINE: Duration = Duration::from_secs(20);
const PLATEAU_REPEATED_ROUNDS: usize = 8;
const PLATEAU_WARM_UP_ROUNDS: usize = PLATEAU_REPEATED_ROUNDS + 1;
/// Twice the ~1 KiB-2 KiB settled baseline drift measured across 27 whole-deployment
/// rounds on aarch64-darwin (940 bytes observed delta across warm-up + 1 + 8 + 9 rounds).
const PLATEAU_HEAP_GROWTH_BYTES: usize = 4 * 1024;
/// Strictly above `PLATEAU_HEAP_GROWTH_BYTES` (`max(4 * heap_growth_bytes, 16 KiB)`)
/// so one-time Linux coverage allocations are rechecked once while steady leaks fail.
const PLATEAU_RECHECKED_GROWTH_BYTES: usize = 16 * 1024;

const PLATEAU_SCHEDULE: Schedule = Schedule {
    repeated_rounds: PLATEAU_REPEATED_ROUNDS,
    warm_up_rounds: PLATEAU_WARM_UP_ROUNDS,
    heap_growth_bytes: PLATEAU_HEAP_GROWTH_BYTES,
    rechecked_growth_bytes: PLATEAU_RECHECKED_GROWTH_BYTES,
    deadline: QUIESCENCE_DEADLINE,
};

#[derive(Clone, Debug, Default)]
struct Counter {
    value: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Step {
    by: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self, step: Step) -> Option<u64> {
        self.value = self.value.checked_add(step.by)?;
        Some(self.value)
    }

    const fn value(&self) -> u64 {
        self.value
    }

    fn echo(&mut self, payload: String) -> usize {
        let len = payload.into_bytes().len();
        let added = u64::try_from(len).expect("payload length fits u64");
        self.value = self.value.checked_add(added).expect("counter fits u64");
        len
    }
}

#[derive(Debug)]
struct GateToken;
type GateProtocol = MessageProtocol<MailAddr, GateToken>;

#[derive(Clone, Copy, Debug)]
struct HoldReply {
    call_id: u64,
    value: u64,
}
type HoldReplyProtocol = MessageProtocol<MailAddr, HoldReply>;

enum GatedCall {
    Hold { call_id: u64, amount: u64 },
    Probe,
}

struct GatedCounter {
    value: u64,
    gate: EstablishedRecipient<GateProtocol>,
    replies: EstablishedRecipient<HoldReplyProtocol>,
}

#[bombay::actor(sends = {
    gate: Vec<EstablishedDelivery<GateProtocol>>,
    replies: Vec<EstablishedDelivery<HoldReplyProtocol>>,
})]
impl GatedCounter {
    fn receive(&mut self, call: GatedCall) -> BehaviorActed<Self> {
        match call {
            GatedCall::Hold { call_id, amount } => {
                self.value = self.value.checked_add(amount).expect("counter fits u64");
                Ok(Actions::cont()
                    .send_gate(EstablishedDelivery::new(self.gate.clone(), GateToken))
                    .send_replies(EstablishedDelivery::new(
                        self.replies.clone(),
                        HoldReply {
                            call_id,
                            value: self.value,
                        },
                    )))
            }
            GatedCall::Probe => {
                panic!("GatedCall::Probe must never be admitted into HostedGated's mailbox")
            }
        }
    }
}

/// Test-local newtype respecting Rust's orphan rule (`E0117`) to expose `GatedCounter`.
struct HostedGated(GatedCounter);

impl HostedGated {
    const fn new(
        gate: EstablishedRecipient<GateProtocol>,
        replies: EstablishedRecipient<HoldReplyProtocol>,
    ) -> Self {
        Self(GatedCounter {
            value: 0,
            gate,
            replies,
        })
    }
}

impl RegisteredActor for HostedGated {
    type Behavior = StopOnShutdown<GatedCounter>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.stop_on_shutdown()
    }
}

/// Per-round instance-scoped observation of `HostedGated::dispatch` admission progress
/// and pure-actor reply routing (outside `GatedCounter::receive`).
struct GatedProgress {
    dispatched: watch::Sender<usize>,
    enqueued: watch::Sender<usize>,
    pending: Mutex<BTreeMap<u64, oneshot::Sender<u64>>>,
}

impl GatedProgress {
    fn new() -> Arc<Self> {
        let (dispatched, _dispatched_rx) = watch::channel(0_usize);
        let (enqueued, _enqueued_rx) = watch::channel(0_usize);
        Arc::new(Self {
            dispatched,
            enqueued,
            pending: Mutex::new(BTreeMap::new()),
        })
    }

    fn record_dispatched(&self) {
        self.dispatched.send_modify(|seen| {
            *seen = seen.checked_add(1).expect("dispatched count fits usize");
        });
    }

    fn record_enqueued(&self) {
        self.enqueued.send_modify(|seen| {
            *seen = seen.checked_add(1).expect("enqueued count fits usize");
        });
    }

    fn dispatched_count(&self) -> usize {
        *self.dispatched.borrow()
    }

    fn enqueued_count(&self) -> usize {
        *self.enqueued.borrow()
    }

    async fn wait_dispatched(&self, target: usize) {
        let mut rx = self.dispatched.subscribe();
        rx.wait_for(|&seen| seen >= target)
            .await
            .expect("dispatched watch stays open");
    }

    async fn wait_enqueued(&self, target: usize) {
        let mut rx = self.enqueued.subscribe();
        rx.wait_for(|&seen| seen >= target)
            .await
            .expect("enqueued watch stays open");
    }

    fn register_reply(&self, call_id: u64) -> oneshot::Receiver<u64> {
        let (tx, rx) = oneshot::channel();
        let mut map = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let replaced = map.insert(call_id, tx);
        assert!(replaced.is_none(), "duplicate call_id {call_id}");
        rx
    }

    fn deliver_reply(&self, reply: HoldReply) {
        let sender = {
            let mut map = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            map.remove(&reply.call_id)
                .expect("every HoldReply matches a pending call_id")
        };
        sender
            .send(reply.value)
            .expect("waiting dispatch receiver stays alive");
    }
}

static NEXT_ROUND_ID: AtomicU64 = AtomicU64::new(1);
static GATED_ROUNDS: OnceLock<Mutex<BTreeMap<u64, Arc<GatedProgress>>>> = OnceLock::new();

fn gated_rounds() -> &'static Mutex<BTreeMap<u64, Arc<GatedProgress>>> {
    GATED_ROUNDS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

struct GatedRoundRegistration {
    round_id: u64,
    progress: Arc<GatedProgress>,
}

impl GatedRoundRegistration {
    fn register() -> Self {
        let round_id = NEXT_ROUND_ID.fetch_add(1, Ordering::Relaxed);
        let progress = GatedProgress::new();
        let mut rounds = gated_rounds()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let replaced = rounds.insert(round_id, Arc::clone(&progress));
        assert!(replaced.is_none(), "unique round_id {round_id}");
        Self { round_id, progress }
    }
}

impl Drop for GatedRoundRegistration {
    fn drop(&mut self) {
        let mut rounds = gated_rounds()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        rounds.remove(&self.round_id);
    }
}

struct HostedGatedClient {
    caller: RemoteCaller,
}

impl Clone for HostedGatedClient {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
        }
    }
}

impl From<RemoteCaller> for HostedGatedClient {
    fn from(caller: RemoteCaller) -> Self {
        Self { caller }
    }
}

impl AsRef<RemoteCaller> for HostedGatedClient {
    fn as_ref(&self) -> &RemoteCaller {
        &self.caller
    }
}

impl fmt::Debug for HostedGatedClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HostedGatedClient")
            .field("caller", &self.caller)
            .finish()
    }
}

impl HostedGatedClient {
    async fn hold(&self, round_id: u64, call_id: u64, amount: u64) -> Result<u64, RemoteCallError> {
        self.caller.call("hold", (round_id, call_id, amount)).await
    }
}

impl RemoteProtocol for HostedGated {
    const PROTOCOL: &'static str = "HostedGated";
    type RemoteClient = HostedGatedClient;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        match method {
            "hold" => Some(OperationPermission::Send),
            _ => None,
        }
    }
}

impl RemoteActor for HostedGated {
    async fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        match call.method() {
            "hold" => {
                let (round_id, call_id, amount): (u64, u64, u64) =
                    call.arguments().map_err(DispatchError::Arguments)?;
                let progress = {
                    let rounds = gated_rounds()
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    Arc::clone(rounds.get(&round_id).expect("registered gated round"))
                };
                let reply_rx = progress.register_reply(call_id);
                progress.record_dispatched();
                calls::local(actor)
                    .send(GatedCall::Hold { call_id, amount })
                    .await?;
                progress.record_enqueued();
                let value = reply_rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&value).map_err(DispatchError::Output)
            }
            method => Err(DispatchError::UnknownMethod(method.into())),
        }
    }
}

/// Every configured limit of one hosting `App`, its exposed actor, and calling `App`s.
#[derive(Debug)]
struct DeploymentLimits {
    hosting: Network,
    calling: Network,
    mailbox: MailboxCapacity,
    wire: json::Limits,
    /// Mirrors `crates/bombay/src/remote/mesh.rs::IN_FLIGHT` (64 per exposed route).
    host_in_flight: NonZeroUsize,
}

/// Concurrent units and byte envelope derived strictly from `DeploymentLimits`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DeploymentCeiling {
    /// Peer `App` TLS links admitted concurrently by the hosting `App`.
    links: usize,
    /// Concurrent in-flight remote calls admitted by the calling `Network` and host route.
    queries: usize,
    /// Concurrent in-flight calls admitted by the hosting route's `IN_FLIGHT` semaphore.
    host_in_flight: usize,
    /// Effective slots in the exposed actor's mailbox.
    mailbox_slots: usize,
    /// Maximum protected request bytes accepted by `json::Limits`.
    input_bytes: usize,
    /// Worst-case wire/buffer envelope derived from byte limits (checked arithmetic).
    buffer_bytes: usize,
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("the deployment ceiling exceeds usize")]
struct CeilingOverflow;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Load {
    AtCapacity,
    OverCapacity,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Limit {
    Sessions,
    TlsConnections,
    CallingQueries,
    HostInFlight,
    WireInputBytes,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ByteContributor {
    ReceiveBufferBytes,
    ReassemblyBytes,
    BatchBytes,
    MaxPendingLinks,
    HostingRetainedQueries,
    ProofBytes,
    TokenBytes,
    Mailbox,
    InputBytes,
    Nesting,
    ParserStates,
    HostInFlight,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateState {
    Holding,
    Released,
}

struct PauseGate {
    entered: watch::Sender<usize>,
    state: watch::Sender<GateState>,
}

impl PauseGate {
    fn new(initial: GateState) -> Arc<Self> {
        let (entered, _entered_rx) = watch::channel(0_usize);
        let (state, _state_rx) = watch::channel(initial);
        Arc::new(Self { entered, state })
    }

    fn set(&self, next: GateState) {
        self.state.send_replace(next);
    }

    fn state(&self) -> GateState {
        *self.state.borrow()
    }

    fn count(&self) -> usize {
        *self.entered.borrow()
    }

    fn subscribe_entered(&self) -> watch::Receiver<usize> {
        self.entered.subscribe()
    }

    async fn wait_entered(&self, target: usize) {
        let mut rx = self.entered.subscribe();
        rx.wait_for(|&seen| seen >= target)
            .await
            .expect("pause gate entered channel stays open");
    }

    async fn enter_and_wait(&self) {
        self.entered.send_modify(|seen| {
            *seen = seen.checked_add(1).expect("entered count fits usize");
        });
        let mut rx = self.state.subscribe();
        rx.wait_for(|state| matches!(state, GateState::Released))
            .await
            .expect("pause gate state channel stays open");
    }
}

enum VerifyHook {
    PassThrough,
    PauseInbound(Arc<PauseGate>),
    PauseReply(Arc<PauseGate>),
}

/// Whether the node proves that it bound its TLS key.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LinkBinding {
    Signed,
    /// Signs other bytes than its binding, and does not notice.
    Forged,
}

struct ControlledIdentity {
    inner: SimulatedMeshIdentity,
    binding: LinkBinding,
    wire: json::Limits,
    hook: VerifyHook,
    last_protected_len: Arc<Mutex<Option<usize>>>,
}

impl ControlledIdentity {
    fn new(inner: SimulatedMeshIdentity, wire: json::Limits, hook: VerifyHook) -> Self {
        Self {
            inner,
            binding: LinkBinding::Signed,
            wire,
            hook,
            last_protected_len: Arc::new(Mutex::new(None)),
        }
    }

    fn with_len_tracker(
        inner: SimulatedMeshIdentity,
        wire: json::Limits,
        hook: VerifyHook,
        last_protected_len: Arc<Mutex<Option<usize>>>,
    ) -> Self {
        Self {
            inner,
            binding: LinkBinding::Signed,
            wire,
            hook,
            last_protected_len,
        }
    }

    const fn with_forged_binding(mut self) -> Self {
        self.binding = LinkBinding::Forged;
        self
    }
}

impl MeshIdentity for ControlledIdentity {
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

    fn wire_limits(&self) -> json::Limits {
        self.wire
    }

    fn sign_transport_binding(&self, message: &[u8]) -> Result<Bytes, AidSignatureRefusal> {
        match self.binding {
            LinkBinding::Signed => self.inner.sign_transport_binding(message),
            LinkBinding::Forged => self.inner.sign_transport_binding(&message[1..]),
        }
    }

    fn verify_transport_binding(
        &self,
        proof: &TransportBindingProof,
    ) -> Result<(), AidSignatureRefusal> {
        match self.binding {
            LinkBinding::Signed => self.inner.verify_transport_binding(proof),
            LinkBinding::Forged => Ok(()),
        }
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + Send + 'a {
        if matches!(input.subject, ProofSubject::Request(_)) {
            let mut slot = self
                .last_protected_len
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *slot = Some(input.protected.len());
        }
        self.inner.protect(input)
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        match (&self.hook, &input.context) {
            (VerifyHook::PauseInbound(gate), VerificationContext::InboundRequest { .. })
            | (
                VerifyHook::PauseReply(gate),
                VerificationContext::Expected(ProofSubject::Reply(_)),
            ) => {
                gate.enter_and_wait().await;
            }
            _ => {}
        }
        self.inner.verify(input).await
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound(claims, request)
    }
}

fn checked_add(left: usize, right: usize) -> Result<usize, CeilingOverflow> {
    left.checked_add(right).ok_or(CeilingOverflow)
}

fn checked_mul(left: usize, right: usize) -> Result<usize, CeilingOverflow> {
    left.checked_mul(right).ok_or(CeilingOverflow)
}

fn offered(capacity: usize, load: Load) -> Result<usize, CeilingOverflow> {
    match load {
        Load::AtCapacity => Ok(capacity),
        Load::OverCapacity => checked_add(capacity, 1),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NetworkRole {
    Hosting,
    Calling,
}

fn network_buffer_bytes(
    network: &Network,
    role: NetworkRole,
    message_envelope: usize,
    omit: Option<ByteContributor>,
) -> Result<usize, CeilingOverflow> {
    let Network {
        layout: _,
        admission: _,
        link_keep_alive: _,
        max_retained_queries,
        max_sessions,
        max_pending_links,
        max_tls_connections,
        batch_bytes,
        receive_buffer_bytes,
        reassembly_bytes,
        tx_data_batches,
        wait_before_drop: _,
        open_timeout: _,
    } = network;
    let active_links = max_sessions.get().min(max_tls_connections.get());
    let pending_links = match omit {
        Some(ByteContributor::MaxPendingLinks) => 0,
        _ => max_pending_links.get(),
    };
    let total_links = checked_add(active_links, pending_links)?;
    let receive = match omit {
        Some(ByteContributor::ReceiveBufferBytes) => 0,
        _ => usize::try_from(receive_buffer_bytes.get()).map_err(|_overflow| CeilingOverflow)?,
    };
    let reassembly_per_link = match omit {
        Some(ByteContributor::ReassemblyBytes) => 0,
        _ => reassembly_bytes.get(),
    };
    let reassembly = checked_mul(total_links, reassembly_per_link)?;
    let batch_per_link = match omit {
        Some(ByteContributor::BatchBytes) => 0,
        _ => checked_mul(tx_data_batches.get(), usize::from(batch_bytes.get()))?,
    };
    let tx_batches = checked_mul(total_links, batch_per_link)?;
    let retained_queries = match (role, omit) {
        (NetworkRole::Hosting, Some(ByteContributor::HostingRetainedQueries)) => 0,
        _ => checked_mul(max_retained_queries.get(), message_envelope)?,
    };
    checked_add(
        checked_add(receive, reassembly)?,
        checked_add(tx_batches, retained_queries)?,
    )
}

impl DeploymentCeiling {
    fn from_limits(limits: &DeploymentLimits) -> Result<Self, CeilingOverflow> {
        Self::derive(limits, None)
    }

    fn derive(
        limits: &DeploymentLimits,
        omit_byte: Option<ByteContributor>,
    ) -> Result<Self, CeilingOverflow> {
        let DeploymentLimits {
            hosting,
            calling,
            mailbox,
            wire:
                json::Limits {
                    input_bytes,
                    proof_bytes,
                    token_bytes,
                    nesting,
                    parser_states,
                },
            host_in_flight,
        } = limits;

        let links = hosting
            .max_sessions
            .get()
            .min(hosting.max_tls_connections.get());
        let queries = calling.max_retained_queries.get().min(host_in_flight.get());
        let mailbox_slots = mailbox.get();

        let input_part = match omit_byte {
            Some(ByteContributor::InputBytes) => 0,
            _ => input_bytes.get(),
        };
        let proof_part = match omit_byte {
            Some(ByteContributor::ProofBytes) => 0,
            _ => proof_bytes.get(),
        };
        let token_part = match omit_byte {
            Some(ByteContributor::TokenBytes) => 0,
            _ => token_bytes.get(),
        };
        let nesting_part = match omit_byte {
            Some(ByteContributor::Nesting) => 0,
            _ => nesting.get(),
        };
        let parser_states_part = match omit_byte {
            Some(ByteContributor::ParserStates) => 0,
            _ => parser_states.get(),
        };
        let parser_budget = checked_mul(
            checked_add(nesting_part, parser_states_part)?,
            size_of::<usize>(),
        )?;
        let message_envelope = checked_add(
            checked_add(input_part, proof_part)?,
            checked_add(token_part, parser_budget)?,
        )?;

        let hosting_network_bytes =
            network_buffer_bytes(hosting, NetworkRole::Hosting, message_envelope, omit_byte)?;
        let per_calling_peer =
            network_buffer_bytes(calling, NetworkRole::Calling, message_envelope, omit_byte)?;
        let all_calling_peers = checked_mul(links, per_calling_peer)?;

        let in_flight_budget = match omit_byte {
            Some(ByteContributor::HostInFlight) => 0,
            _ => checked_mul(host_in_flight.get(), message_envelope)?,
        };
        let mailbox_budget = match omit_byte {
            Some(ByteContributor::Mailbox) => 0,
            _ => checked_mul(mailbox_slots, message_envelope)?,
        };

        let buffer_bytes = checked_add(
            checked_add(hosting_network_bytes, all_calling_peers)?,
            checked_add(in_flight_budget, mailbox_budget)?,
        )?;

        Ok(Self {
            links,
            queries,
            host_in_flight: host_in_flight.get(),
            mailbox_slots,
            input_bytes: input_bytes.get(),
            buffer_bytes,
        })
    }

    fn omitting_enforced(
        limits: &DeploymentLimits,
        omitted: Limit,
    ) -> Result<Self, CeilingOverflow> {
        let mut ceiling = Self::from_limits(limits)?;
        match omitted {
            Limit::Sessions => {
                ceiling.links = limits.hosting.max_tls_connections.get();
            }
            Limit::TlsConnections => {
                ceiling.links = limits.hosting.max_sessions.get();
            }
            Limit::CallingQueries => {
                ceiling.queries = limits.host_in_flight.get();
            }
            Limit::HostInFlight => {
                ceiling.queries = limits.calling.max_retained_queries.get();
                ceiling.host_in_flight = limits.calling.max_retained_queries.get();
            }
            Limit::WireInputBytes => {
                ceiling.input_bytes = DEFAULT_MESH_WIRE_LIMITS.input_bytes.get();
            }
        }
        Ok(ceiling)
    }
}

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("deployment-ceiling")).expect("valid test deployment")
}

struct ReservedEndpoint {
    port: u16,
    locator: String,
}

fn fresh_listen_endpoint() -> ReservedEndpoint {
    let listener = reserve_listener();
    let port = listener
        .local_addr()
        .expect("reserved listener address")
        .port();
    drop(listener);
    ReservedEndpoint {
        port,
        locator: format!("localhost:{port}"),
    }
}

fn bounded_peer_network(locator: String) -> Network {
    Network::peer(Some(endpoints(vec![locator])), None)
}

fn bounded_client_network(locator: String) -> Network {
    Network::client(endpoints(vec![locator]))
}

fn clone_network(source: &Network, layout: NetworkLayout) -> Network {
    Network {
        layout,
        admission: source.admission.clone(),
        link_keep_alive: source.link_keep_alive,
        max_retained_queries: source.max_retained_queries,
        max_sessions: source.max_sessions,
        max_pending_links: source.max_pending_links,
        max_tls_connections: source.max_tls_connections,
        batch_bytes: source.batch_bytes,
        receive_buffer_bytes: source.receive_buffer_bytes,
        reassembly_bytes: source.reassembly_bytes,
        tx_data_batches: source.tx_data_batches,
        wait_before_drop: source.wait_before_drop,
        open_timeout: source.open_timeout,
    }
}

fn limits_for_limit(limit: Limit, locator: &str) -> DeploymentLimits {
    let mut hosting = bounded_peer_network(locator.to_owned());
    let mut calling = bounded_client_network(locator.to_owned());
    hosting.max_sessions = OTHER;
    hosting.max_tls_connections = OTHER;
    hosting.max_pending_links = OTHER;
    hosting.max_retained_queries = OTHER;
    calling.max_sessions = OTHER;
    calling.max_tls_connections = OTHER;
    calling.max_pending_links = OTHER;
    calling.max_retained_queries = OTHER;
    let mut wire = DEFAULT_MESH_WIRE_LIMITS;
    match limit {
        Limit::Sessions => {
            hosting.max_sessions = BOUND;
        }
        Limit::TlsConnections => {
            hosting.max_tls_connections = BOUND;
        }
        Limit::CallingQueries => {
            calling.max_retained_queries = BOUND;
        }
        Limit::HostInFlight => {
            hosting.max_retained_queries = HOST_IN_FLIGHT_CALLING_QUERIES;
            calling.max_retained_queries = HOST_IN_FLIGHT_CALLING_QUERIES;
        }
        Limit::WireInputBytes => {
            wire.input_bytes = WIRE_INPUT_BOUND;
            wire.token_bytes = WIRE_INPUT_BOUND;
        }
    }
    DeploymentLimits {
        hosting,
        calling,
        mailbox: MailboxCapacity::new(MAILBOX_SLOTS.get()).expect("positive mailbox capacity"),
        wire,
        host_in_flight: HOST_ROUTE_IN_FLIGHT,
    }
}

fn whole_deployment_limits(locator: &str) -> DeploymentLimits {
    let link_slots = NonZeroUsize::new(4).expect("four link slots");
    let query_slots = NonZeroUsize::new(16).expect("sixteen query slots");
    let mut hosting = bounded_peer_network(locator.to_owned());
    let mut calling = bounded_client_network(locator.to_owned());
    hosting.max_sessions = link_slots;
    hosting.max_tls_connections = link_slots;
    hosting.max_pending_links = link_slots;
    hosting.max_retained_queries = query_slots;
    calling.max_sessions = link_slots;
    calling.max_tls_connections = link_slots;
    calling.max_pending_links = link_slots;
    calling.max_retained_queries = query_slots;
    DeploymentLimits {
        hosting,
        calling,
        mailbox: MailboxCapacity::new(MAILBOX_SLOTS.get()).expect("positive mailbox capacity"),
        wire: DEFAULT_MESH_WIRE_LIMITS,
        host_in_flight: HOST_ROUTE_IN_FLIGHT,
    }
}

/// The hosting application and the counter it exposes.
struct CounterHost {
    app: RunningApp,
    counter: ActorRef<Counter>,
}

async fn start_counter_host(
    network: Network,
    wire: json::Limits,
    mailbox: MailboxCapacity,
    hook: VerifyHook,
) -> CounterHost {
    let identity = ControlledIdentity::new(
        SimulatedMeshIdentity::new(aid(HOST), deployment(), network, SECRET),
        wire,
        hook,
    );
    let mut app = App::begin()
        .mailbox_capacity(mailbox)
        .test_identity(identity)
        .open()
        .await
        .expect("counter host starts");
    let counter = app
        .actor(Counter::default().expose())
        .await
        .expect("counter host starts");
    CounterHost {
        app: app.ready().await.expect("counter host starts"),
        counter,
    }
}

async fn try_start_caller(
    caller_aid: &str,
    network: Network,
    wire: json::Limits,
    hook: VerifyHook,
    len_tracker: Option<Arc<Mutex<Option<usize>>>>,
) -> Result<RunningApp, StartupError> {
    let sim = SimulatedMeshIdentity::new(aid(caller_aid), deployment(), network, SECRET);
    let identity = match len_tracker {
        Some(tracker) => ControlledIdentity::with_len_tracker(sim, wire, hook, tracker),
        None => ControlledIdentity::new(sim, wire, hook),
    };
    open_caller(identity).await
}

async fn open_caller(identity: ControlledIdentity) -> Result<RunningApp, StartupError> {
    let app = App::begin().test_identity(identity).open().await?;
    app.ready().await
}

fn caller_aid_for(index: usize) -> &'static str {
    match index % 4 {
        0 => CALLER_A,
        1 => CALLER_B,
        2 => CALLER_C,
        _ => CALLER_D,
    }
}

#[derive(Debug, Eq, PartialEq)]
struct LinkOutcome {
    admitted: usize,
    refused: usize,
}

async fn exercise_link_limit(limit: Limit, target_links: usize) -> LinkOutcome {
    let endpoint = fresh_listen_endpoint();
    let limits = limits_for_limit(limit, &endpoint.locator);
    let wire = limits.wire;
    let mailbox = limits.mailbox;
    let calling_limits = limits.calling;
    let host = start_counter_host(limits.hosting, wire, mailbox, VerifyHook::PassThrough).await;

    let mut connected = Vec::new();
    let mut refused = 0_usize;
    for index in 0..target_links {
        let client_network = clone_network(
            &calling_limits,
            client_layout(endpoints(vec![endpoint.locator.clone()])),
        );
        match try_start_caller(
            caller_aid_for(index),
            client_network,
            wire,
            VerifyHook::PassThrough,
            None,
        )
        .await
        {
            Ok(peer) => {
                let value = peer
                    .remote::<Counter>(aid(HOST))
                    .with_timeout(CALL_TIMEOUT)
                    .increment(Step { by: 1 })
                    .await
                    .expect("admitted peer completes remote call");
                assert!(value.is_some(), "counter increments");
                connected.push(peer);
            }
            Err(StartupError::Mesh {
                error: MeshStartupError::Transport(TransportStartupError::Open { .. }),
                started,
            }) => {
                assert!(started.actors().is_empty());
                refused = refused.checked_add(1).expect("refused count fits");
            }
            Err(other) => panic!("unexpected startup outcome for {limit:?}: {other:?}"),
        }
    }

    let admitted = connected.len();
    for peer in connected {
        peer.shutdown().await.expect("calling peer retires");
    }
    host.app.shutdown().await.expect("hosting app retires");
    LinkOutcome { admitted, refused }
}

#[derive(Debug, Eq, PartialEq)]
struct QueryOutcome {
    succeeded: usize,
    refused_transport: usize,
    uncertain_no_reply: usize,
}

async fn send_extra_queries(
    limit: Limit,
    counter: &RemoteRef<Counter>,
    extra_count: usize,
) -> QueryOutcome {
    let mut refused_transport = 0_usize;
    let mut uncertain_no_reply = 0_usize;
    let mut succeeded = 0_usize;
    for _ in 0..extra_count {
        let started = Instant::now();
        match counter.clone().increment(Step { by: 1 }).await {
            Ok(Some(_)) => {
                succeeded = succeeded.checked_add(1).expect("count fits");
            }
            Err(RemoteCallError::Refused(RemoteRefusal::Transport(_))) => {
                assert!(
                    started.elapsed() < FAST_SETTLE_BOUND,
                    "{limit:?} transport refusal must settle immediately, not via CALL_TIMEOUT"
                );
                refused_transport = refused_transport.checked_add(1).expect("count fits");
            }
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)) => {
                assert!(
                    started.elapsed() < FAST_SETTLE_BOUND,
                    "{limit:?} ingress drop must settle via native Zenoh EOF before CALL_TIMEOUT"
                );
                uncertain_no_reply = uncertain_no_reply.checked_add(1).expect("count fits");
            }
            other => panic!("unexpected extra query outcome for {limit:?}: {other:?}"),
        }
    }
    QueryOutcome {
        succeeded,
        refused_transport,
        uncertain_no_reply,
    }
}

async fn collect_admitted_increments(
    limit: Limit,
    admitted_calls: &mut JoinSet<Result<Option<u64>, RemoteCallError>>,
) -> usize {
    let mut succeeded = 0_usize;
    while let Some(joined) = admitted_calls.join_next().await {
        match joined.expect("admitted call task joins") {
            Ok(Some(_)) => {
                succeeded = succeeded.checked_add(1).expect("count fits");
            }
            other => panic!("admitted {limit:?} call failed after release: {other:?}"),
        }
    }
    succeeded
}

/// Retries ONLY transient warm-up permit-release refusals (`NoPermits` on
/// `CallingQueries`, `NoReply` on `HostInFlight`) while `pause.state()` is still
/// `GateState::Holding`, within `deadline` and `MAX_WARMUP_RETRIES`. Once `PauseGate`
/// transitions to `GateState::Released`, no call is ever retried; `send_extra_queries`
/// also stays strictly single-shot.
async fn send_admitted_increment(
    target: RemoteRef<Counter>,
    limit: Limit,
    pause: Arc<PauseGate>,
    deadline: Instant,
) -> Result<Option<u64>, RemoteCallError> {
    let mut retries = 0_usize;
    let mut backoff = QUIESCENCE_POLL;
    loop {
        let outcome = target.increment(Step { by: 1 }).await;
        match (limit, &outcome) {
            (Limit::CallingQueries, Err(RemoteCallError::Refused(RemoteRefusal::Transport(_))))
            | (Limit::HostInFlight, Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)))
                if pause.state() == GateState::Holding
                    && retries < MAX_WARMUP_RETRIES
                    && Instant::now() < deadline =>
            {
                retries = retries.checked_add(1).expect("retry count fits usize");
                sleep(backoff).await;
                backoff = backoff.saturating_mul(2).min(MAX_WARMUP_BACKOFF);
            }
            _ => return outcome,
        }
    }
}

async fn wait_for_paused_admissions(
    limit: Limit,
    pause: &PauseGate,
    expected_entered: usize,
    admitted_calls: &mut JoinSet<Result<Option<u64>, RemoteCallError>>,
) {
    let mut entered_rx = pause.subscribe_entered();
    loop {
        if *entered_rx.borrow_and_update() >= expected_entered {
            return;
        }
        tokio::select! {
            changed = entered_rx.changed() => {
                changed.expect("pause gate entered channel stays open");
            }
            early = admitted_calls.join_next() => {
                let outcome = early
                    .expect("admitted_calls remains non-empty while filling capacity")
                    .expect("admitted call task joins");
                panic!(
                    "admitted {limit:?} call exited before reaching capacity ({}/{}): {outcome:?}",
                    pause.count(),
                    expected_entered
                );
            }
        }
    }
}

async fn start_query_callers(
    limit: Limit,
    calling_limits: &Network,
    locator: &str,
    wire: json::Limits,
) -> Vec<RunningApp> {
    let caller_aids: &[&str] = match limit {
        // Two calling sessions split 64 HostInFlight calls into 32 each so even
        // a warm-up retry stays well inside the 64-bit per-caller ReplayWindow.
        Limit::HostInFlight => &[CALLER_A, CALLER_B],
        _ => &[CALLER_A],
    };
    let mut callers = Vec::with_capacity(caller_aids.len());
    for caller_aid in caller_aids {
        let network = clone_network(
            calling_limits,
            client_layout(endpoints(vec![locator.to_owned()])),
        );
        callers.push(
            try_start_caller(caller_aid, network, wire, VerifyHook::PassThrough, None)
                .await
                .expect("query caller starts"),
        );
    }
    callers
}

async fn warm_up_query_refs(refs: &[RemoteRef<Counter>]) {
    for target in refs {
        let initial = target.value().await.expect("warm-up discovery call");
        assert_eq!(initial, 0);
    }
}

async fn shutdown_query_callers(callers: Vec<RunningApp>) {
    for caller in callers {
        caller.shutdown().await.expect("caller retires");
    }
}

/// Exercises `CallingQueries` or `HostInFlight` with `admitted_count` paused calls
/// followed by `extra_count` calls using `CALL_TIMEOUT` (never a short mask timeout).
/// Verifies that every refused/dropped extra call settles well before `CALL_TIMEOUT`,
/// never enters hosting `verify`, and never mutates `Counter`.
async fn exercise_query_limit(
    limit: Limit,
    admitted_count: usize,
    extra_count: usize,
) -> QueryOutcome {
    let endpoint = fresh_listen_endpoint();
    let limits = limits_for_limit(limit, &endpoint.locator);
    let wire = limits.wire;
    let mailbox = limits.mailbox;
    let pause = PauseGate::new(GateState::Released);
    let host = start_counter_host(
        limits.hosting,
        wire,
        mailbox,
        VerifyHook::PauseInbound(Arc::clone(&pause)),
    )
    .await;
    let callers = start_query_callers(limit, &limits.calling, &endpoint.locator, wire).await;
    let refs: Vec<RemoteRef<Counter>> = callers
        .iter()
        .map(|peer| peer.remote::<Counter>(aid(HOST)).with_timeout(CALL_TIMEOUT))
        .collect();

    warm_up_query_refs(&refs).await;
    let expected_entered = pause
        .count()
        .checked_add(admitted_count)
        .expect("entered target fits");
    pause.set(GateState::Holding);

    let fill_deadline = Instant::now() + FAST_SETTLE_BOUND;
    let mut admitted_calls = JoinSet::new();
    for index in 0..admitted_count {
        let target = refs[index % refs.len()].clone();
        admitted_calls.spawn(send_admitted_increment(
            target,
            limit,
            Arc::clone(&pause),
            fill_deadline,
        ));
    }
    wait_for_paused_admissions(limit, &pause, expected_entered, &mut admitted_calls).await;

    let mut outcome = send_extra_queries(limit, &refs[0], extra_count).await;

    // Prove no refused/dropped extra call ever entered hosting `verify`.
    assert_eq!(
        pause.count(),
        expected_entered,
        "extra calls beyond {limit:?} must never enter hosting verify"
    );

    pause.set(GateState::Released);
    let admitted_succeeded = collect_admitted_increments(limit, &mut admitted_calls).await;
    assert_eq!(
        pause.count(),
        expected_entered,
        "no retry or extra {limit:?} call may enter hosting verify after release"
    );
    outcome.succeeded = outcome
        .succeeded
        .checked_add(admitted_succeeded)
        .expect("count fits");

    // Prove only the admitted calls executed on `Counter` (querying the local
    // host actor directly avoids racing caller-side Zenoh `ReplyFinal` permit release).
    let expected_value = u64::try_from(admitted_count).expect("admitted count fits u64");
    assert_eq!(
        host.counter
            .value()
            .await
            .expect("final host counter value after query limit test"),
        expected_value,
        "extra calls beyond {limit:?} must never execute on Counter"
    );

    shutdown_query_callers(callers).await;
    host.app.shutdown().await.expect("host retires");
    outcome
}

#[derive(Debug, Eq, PartialEq)]
enum WireOutcome {
    Accepted {
        payload_len: usize,
        protected_len: usize,
    },
    RefusedInputBytes,
}

async fn exercise_wire_input_bytes(target_protected_bytes: usize) -> WireOutcome {
    let endpoint = fresh_listen_endpoint();
    let limits = limits_for_limit(Limit::WireInputBytes, &endpoint.locator);
    let wire = limits.wire;
    let mailbox = limits.mailbox;
    let host = start_counter_host(limits.hosting, wire, mailbox, VerifyHook::PassThrough).await;
    let tracker = Arc::new(Mutex::new(None));
    let caller = try_start_caller(
        CALLER_A,
        limits.calling,
        wire,
        VerifyHook::PassThrough,
        Some(Arc::clone(&tracker)),
    )
    .await
    .expect("caller starts");
    let counter = caller
        .remote::<Counter>(aid(HOST))
        .with_timeout(CALL_TIMEOUT);

    // Sequence 0 probes the exact protected envelope size for this caller/host runtime pair.
    assert_eq!(
        counter.echo(String::new()).await.expect("empty echo probe"),
        0
    );
    let empty_len = {
        let guard = tracker.lock().unwrap_or_else(PoisonError::into_inner);
        guard.expect("empty echo recorded its protected length")
    };
    let pad_len = target_protected_bytes
        .checked_sub(empty_len)
        .expect("target protected length exceeds empty envelope");
    // Sequence 1 still uses a single decimal digit, matching sequence 0's encoded length.
    let outcome = match counter.echo("a".repeat(pad_len)).await {
        Ok(echoed) => {
            let protected_len = {
                let guard = tracker.lock().unwrap_or_else(PoisonError::into_inner);
                guard.expect("accepted echo recorded its protected length")
            };
            WireOutcome::Accepted {
                payload_len: echoed,
                protected_len,
            }
        }
        Err(RemoteCallError::Refused(RemoteRefusal::WireLimits(json::Error::InputBytes))) => {
            WireOutcome::RefusedInputBytes
        }
        other => panic!("unexpected wire-limit outcome: {other:?}"),
    };

    caller.shutdown().await.expect("caller retires");
    host.app.shutdown().await.expect("host retires");
    outcome
}

/// Opens a raw TCP connection to `"localhost:<port>"` (matching Zenoh's listener
/// resolution on dual-stack hosts), writes a truncated TLS `ClientHello` record,
/// half-closes writes, and reads until the hosting TLS listener closes/resets
/// the socket — proving server-side rejection and teardown.
async fn abort_client_hello_against(port: u16) {
    task::spawn_blocking(move || {
        let mut stream =
            TcpStream::connect(("localhost", port)).expect("aborted probe connects to host TLS");
        stream
            .set_write_timeout(Some(FAST_SETTLE_BOUND))
            .expect("bounded write timeout");
        stream
            .set_read_timeout(Some(FAST_SETTLE_BOUND))
            .expect("bounded read timeout");
        // TLS record header (0x16 Handshake, TLS 1.0 record layer, 64-byte declared length)
        // followed by only a truncated ClientHello prefix before write-half EOF.
        let truncated_client_hello = [0x16_u8, 0x03, 0x01, 0x00, 0x40, 0x01, 0x00, 0x00, 0x3c];
        stream
            .write_all(&truncated_client_hello)
            .expect("truncated ClientHello writes");
        stream
            .shutdown(Shutdown::Write)
            .expect("write-half shutdown delivers EOF to hosting TLS listener");
        let mut response = Vec::new();
        match stream.read_to_end(&mut response) {
            Ok(_) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::BrokenPipe
                ) => {}
            Err(err) => panic!("hosting TLS listener did not close aborted handshake: {err}"),
        }
    })
    .await
    .expect("aborted ClientHello task joins");
}

struct HeldWorkload {
    gate: ExternalActor<GateProtocol>,
    reply_pause: Arc<PauseGate>,
    blocked_senders: JoinSet<Result<u64, RemoteCallError>>,
    held_replies: JoinSet<Result<Option<u64>, RemoteCallError>>,
    mailbox_slots: usize,
}

async fn start_client_from_template(
    caller_aid: &str,
    template: &Network,
    locator: &str,
    wire: json::Limits,
    hook: VerifyHook,
) -> RunningApp {
    let network = clone_network(template, client_layout(endpoints(vec![locator.to_owned()])));
    try_start_caller(caller_aid, network, wire, hook, None)
        .await
        .expect("calling peer starts")
}

/// Retries `TransportStartupError::Open` within `LINK_RECOVERY_DEADLINE` after
/// async peer shutdowns or aborted handshakes so server-side TCP close
/// processing never races 4/4 slot re-acquisition while a leaked slot still fails.
async fn connect_recovering_slot(
    caller_aid: &str,
    template: &Network,
    locator: &str,
    wire: json::Limits,
    expected_counter: u64,
) -> RunningApp {
    let started = Instant::now();
    loop {
        let network = clone_network(template, client_layout(endpoints(vec![locator.to_owned()])));
        match try_start_caller(caller_aid, network, wire, VerifyHook::PassThrough, None).await {
            Ok(peer) => {
                let observed = peer
                    .remote::<Counter>(aid(HOST))
                    .with_timeout(CALL_TIMEOUT)
                    .value()
                    .await
                    .expect("recovered link slot answers over TLS");
                assert_eq!(observed, expected_counter);
                return peer;
            }
            Err(StartupError::Mesh {
                error: MeshStartupError::Transport(TransportStartupError::Open { .. }),
                started: retired,
            }) if started.elapsed() < LINK_RECOVERY_DEADLINE => {
                assert!(retired.actors().is_empty());
                sleep(QUIESCENCE_POLL).await;
            }
            Err(other) => {
                panic!("TLS link slot did not recover within {LINK_RECOVERY_DEADLINE:?}: {other:?}")
            }
        }
    }
}

struct StartedWholeHost {
    host: RunningApp,
    gate: ExternalActor<GateProtocol>,
    actor_recipient: EstablishedRecipient<bombay::ProtocolOf<HostedGated>>,
    round: GatedRoundRegistration,
    reply_router: JoinHandle<()>,
}

async fn route_hold_replies(
    mut replies: ExternalActor<HoldReplyProtocol>,
    progress: Arc<GatedProgress>,
) {
    for _ in 0..GATED_CALLS_COUNT {
        let received = replies
            .receive()
            .await
            .expect("every pure HoldReply arrives");
        progress.deliver_reply(received.message);
    }
}

async fn start_whole_deployment_host(
    hosting: Network,
    wire: json::Limits,
    mailbox: MailboxCapacity,
) -> StartedWholeHost {
    let round = GatedRoundRegistration::register();
    let host_identity = ControlledIdentity::new(
        SimulatedMeshIdentity::new(aid(HOST), deployment(), hosting, SECRET),
        wire,
        VerifyHook::PassThrough,
    );
    let mut host = App::begin()
        .mailbox_capacity(mailbox)
        .test_identity(host_identity)
        .open()
        .await
        .expect("whole-deployment host starts");
    let gate = host
        .external::<GateProtocol>()
        .expect("external gate actor");
    let gate_recipient = gate.recipient();
    for _ in 0..mailbox.get() {
        gate.try_send(&gate_recipient, GateToken)
            .expect("pre-filling gate slot succeeds");
    }
    assert!(
        matches!(
            gate.try_send(&gate_recipient, GateToken),
            Err(TrySendError::Full(_))
        ),
        "gate mailbox is full before start"
    );

    let replies = host
        .external::<HoldReplyProtocol>()
        .expect("external hold-reply actor");
    let reply_recipient = replies.recipient();
    let reply_router = tokio::spawn(route_hold_replies(replies, Arc::clone(&round.progress)));

    let gated = host
        .actor(HostedGated::new(gate_recipient, reply_recipient).expose())
        .await
        .expect("whole-deployment host starts");
    let _counter = host
        .actor(Counter::default().expose())
        .await
        .expect("whole-deployment host starts");
    let host = host.ready().await.expect("whole-deployment host starts");
    let actor_recipient = calls::local(&gated)
        .recipient()
        .expect("single exposed actor has an exact recipient");
    StartedWholeHost {
        host,
        gate,
        actor_recipient,
        round,
        reply_router,
    }
}

/// Exercises retiring live TLS links, a refused forged KERI-TLS handshake, an aborted
/// raw TCP `ClientHello` directly against the hosting listener, and 4/4 link-slot
/// recovery while mailbox backpressure and unconsumed replies remain held.
async fn exercise_retiring_and_refused_tls_links(
    endpoint: &ReservedEndpoint,
    calling_limits: &Network,
    wire: json::Limits,
) {
    let peer_3 =
        connect_recovering_slot(CALLER_C, calling_limits, &endpoint.locator, wire, 20).await;
    peer_3
        .shutdown()
        .await
        .expect("peer 3 retires its TLS link");

    let replacement =
        connect_recovering_slot(CALLER_D, calling_limits, &endpoint.locator, wire, 20).await;
    replacement
        .shutdown()
        .await
        .expect("replacement peer retires");

    // Refused KERI-TLS handshake with a forged binding directly against the hosting App's TLS listener.
    let forged_refused = open_caller(
        ControlledIdentity::new(
            SimulatedMeshIdentity::new(
                aid(CALLER_C),
                deployment(),
                bounded_client_network(endpoint.locator.clone()),
                SECRET,
            ),
            wire,
            VerifyHook::PassThrough,
        )
        .with_forged_binding(),
    )
    .await;
    assert!(
        matches!(
            forged_refused,
            Err(StartupError::Mesh {
                error: MeshStartupError::Transport(TransportStartupError::Open { .. }),
                ..
            })
        ),
        "a client that did not sign its TLS binding must be refused by the hosting listener: {forged_refused:?}"
    );

    // Aborted raw TCP ClientHello directly against the hosting App's TLS listener.
    abort_client_hello_against(endpoint.port).await;

    // Prove all `ceiling.links` (4) slots are usable simultaneously (peer_1 + peer_2 + slot_3 + slot_4).
    let slot_3 =
        connect_recovering_slot(CALLER_C, calling_limits, &endpoint.locator, wire, 20).await;
    let slot_4 =
        connect_recovering_slot(CALLER_D, calling_limits, &endpoint.locator, wire, 20).await;
    slot_4.shutdown().await.expect("slot 4 retires");
    slot_3.shutdown().await.expect("slot 3 retires");
}

async fn release_and_verify_held_workload(
    mut workload: HeldWorkload,
    reply_router: JoinHandle<()>,
) {
    workload.reply_pause.set(GateState::Released);
    let expected_gate_tokens = workload
        .mailbox_slots
        .checked_add(GATED_CALLS_COUNT)
        .expect("token count fits");
    let drain_gate = async {
        for _ in 0..expected_gate_tokens {
            let received = workload
                .gate
                .receive()
                .await
                .expect("every pre-filled and Hold gate token arrives");
            let GateToken = received.message;
        }
    };
    let collect_gated = async {
        let mut values = Vec::with_capacity(GATED_CALLS_COUNT);
        while let Some(joined) = workload.blocked_senders.join_next().await {
            values.push(
                joined
                    .expect("blocked sender task joins")
                    .expect("blocked Hold call succeeds after gate drain"),
            );
        }
        values.sort_unstable();
        values
    };
    let collect_replies = async {
        let mut values = Vec::with_capacity(UNCONSUMED_REPLIES_COUNT);
        while let Some(joined) = workload.held_replies.join_next().await {
            values.push(
                joined
                    .expect("held reply task joins")
                    .expect("held reply succeeds after release")
                    .expect("counter increment does not overflow"),
            );
        }
        values.sort_unstable();
        values
    };

    let ((), gated_values, reply_values) = tokio::join!(drain_gate, collect_gated, collect_replies);
    assert_eq!(gated_values, vec![1, 2, 3, 4]);
    assert_eq!(reply_values, vec![10, 20]);
    reply_router.await.expect("hold reply router joins cleanly");
    drop(workload.gate);
}

struct ActivePeers {
    first: RunningApp,
    second: RunningApp,
}

async fn hold_backpressure_and_replies(
    peers: &ActivePeers,
    gate: ExternalActor<GateProtocol>,
    actor_recipient: &EstablishedRecipient<bombay::ProtocolOf<HostedGated>>,
    round: &GatedRoundRegistration,
    reply_pause: Arc<PauseGate>,
    mailbox_slots: usize,
) -> HeldWorkload {
    let gated_ref = peers
        .first
        .remote::<HostedGated>(aid(HOST))
        .with_timeout(CALL_TIMEOUT);
    let mut blocked_senders = JoinSet::new();
    for call_id in 0..GATED_CALLS_COUNT {
        let target = gated_ref.clone();
        let round_id = round.round_id;
        let id = u64::try_from(call_id).expect("call_id fits u64");
        blocked_senders.spawn(async move { target.hold(round_id, id, 1).await });
    }

    let reply_counter = peers
        .second
        .remote::<Counter>(aid(HOST))
        .with_timeout(CALL_TIMEOUT);
    let mut held_replies = JoinSet::new();
    for _ in 0..UNCONSUMED_REPLIES_COUNT {
        let target = reply_counter.clone();
        held_replies.spawn(async move { target.increment(Step { by: 10 }).await });
    }

    // Wait for all 4 dispatches to enter and exactly 3 (`1` dequeued & parked on `gate`
    // + `mailbox_slots` filling `HostedGated`'s mailbox) to complete `send().await`.
    // That proves call #4 is genuinely blocked inside `send_from().await` without
    // mutating the mailbox with retries.
    let expected_enqueued = mailbox_slots
        .checked_add(1)
        .expect("enqueued bound fits usize");
    round.progress.wait_dispatched(GATED_CALLS_COUNT).await;
    round.progress.wait_enqueued(expected_enqueued).await;
    reply_pause.wait_entered(UNCONSUMED_REPLIES_COUNT).await;
    assert_eq!(
        round.progress.enqueued_count(),
        expected_enqueued,
        "call #4 must remain blocked on HostedGated's full mailbox"
    );
    assert!(
        matches!(
            gate.try_send(actor_recipient, GatedCall::Probe),
            Err(TrySendError::Full(_))
        ),
        "single non-mutating probe confirms HostedGated's mailbox is full"
    );

    HeldWorkload {
        gate,
        reply_pause,
        blocked_senders,
        held_replies,
        mailbox_slots,
    }
}

fn assert_boundaries_still_held(
    round: &GatedRoundRegistration,
    workload: &HeldWorkload,
    actor_recipient: &EstablishedRecipient<bombay::ProtocolOf<HostedGated>>,
    reply_pause: &PauseGate,
) {
    let expected_enqueued = workload
        .mailbox_slots
        .checked_add(1)
        .expect("enqueued bound fits usize");
    assert_eq!(
        round.progress.dispatched_count(),
        GATED_CALLS_COUNT,
        "all 4 HostedGated dispatches remain tracked"
    );
    assert_eq!(
        round.progress.enqueued_count(),
        expected_enqueued,
        "call #4 must still be blocked on HostedGated's mailbox while TLS links retired"
    );
    assert!(
        matches!(
            workload.gate.try_send(actor_recipient, GatedCall::Probe),
            Err(TrySendError::Full(_))
        ),
        "single non-mutating probe confirms HostedGated mailbox is still full while TLS links retired"
    );
    assert_eq!(
        reply_pause.count(),
        UNCONSUMED_REPLIES_COUNT,
        "unconsumed replies must still be held while TLS links retired"
    );
}

/// Runs one complete simultaneous whole-deployment `AtCapacity` round (Design §4c):
/// 1. Blocked mailbox senders on `HostedGated` (pure async via `EstablishedDelivery` to full `gate`).
/// 2. Unconsumed replies held simultaneously at Calling Peer #2 (`VerifyHook::PauseReply`).
/// 3. Genuinely retiring live TLS links + refused forged KERI-TLS handshake + aborted TCP `ClientHello`
///    against the hosting listener, followed by full 4/4 link capacity recovery, all while (1) and (2)
///    remain held!
async fn run_whole_deployment_at_capacity_round() -> DeploymentCeiling {
    let endpoint = fresh_listen_endpoint();
    let limits = whole_deployment_limits(&endpoint.locator);
    let ceiling = DeploymentCeiling::from_limits(&limits).expect("whole-deployment ceiling fits");
    let wire = limits.wire;
    let mailbox = limits.mailbox;
    let calling_limits = limits.calling;

    let StartedWholeHost {
        host,
        gate,
        actor_recipient,
        round,
        reply_router,
    } = start_whole_deployment_host(limits.hosting, wire, mailbox).await;

    let reply_pause = PauseGate::new(GateState::Holding);
    let peers = ActivePeers {
        first: start_client_from_template(
            CALLER_A,
            &calling_limits,
            &endpoint.locator,
            wire,
            VerifyHook::PassThrough,
        )
        .await,
        second: start_client_from_template(
            CALLER_B,
            &calling_limits,
            &endpoint.locator,
            wire,
            VerifyHook::PauseReply(Arc::clone(&reply_pause)),
        )
        .await,
    };

    // (1) Blocked mailbox senders on `HostedGated` and (2) unconsumed replies on `peers.second`.
    let workload = hold_backpressure_and_replies(
        &peers,
        gate,
        &actor_recipient,
        &round,
        Arc::clone(&reply_pause),
        mailbox.get(),
    )
    .await;

    // (3) Retiring live TLS links + refused/aborted handshakes while (1) and (2) remain held.
    exercise_retiring_and_refused_tls_links(&endpoint, &calling_limits, wire).await;
    assert_boundaries_still_held(&round, &workload, &actor_recipient, &reply_pause);

    // (4) Release gate + held replies concurrently and assert every single admitted call.
    release_and_verify_held_workload(workload, reply_router).await;
    assert_eq!(
        round.progress.enqueued_count(),
        GATED_CALLS_COUNT,
        "call #4 enqueued and completed after gate drained"
    );

    peers.second.shutdown().await.expect("peer 2 retires");
    peers.first.shutdown().await.expect("peer 1 retires");
    host.shutdown().await.expect("host retires");
    drop(round);
    ceiling
}

#[test]
fn ceiling_derivation_rejects_overflow_on_every_arithmetic_step() {
    assert_eq!(
        offered(usize::MAX, Load::OverCapacity),
        Err(CeilingOverflow)
    );
    assert_eq!(offered(usize::MAX, Load::AtCapacity), Ok(usize::MAX));

    let endpoint = fresh_listen_endpoint();
    let mut overflowing_reassembly = whole_deployment_limits(&endpoint.locator);
    overflowing_reassembly.hosting.reassembly_bytes = NonZeroUsize::MAX;
    assert_eq!(
        DeploymentCeiling::from_limits(&overflowing_reassembly),
        Err(CeilingOverflow)
    );

    let mut overflowing_wire = whole_deployment_limits(&endpoint.locator);
    overflowing_wire.wire.input_bytes = NonZeroUsize::MAX;
    assert_eq!(
        DeploymentCeiling::from_limits(&overflowing_wire),
        Err(CeilingOverflow)
    );

    let mut overflowing_pending = whole_deployment_limits(&endpoint.locator);
    overflowing_pending.hosting.max_pending_links = NonZeroUsize::MAX;
    assert_eq!(
        DeploymentCeiling::from_limits(&overflowing_pending),
        Err(CeilingOverflow)
    );
}

#[test]
fn omitting_any_byte_budget_contributor_strictly_lowers_buffer_bytes() {
    let endpoint = fresh_listen_endpoint();
    let limits = whole_deployment_limits(&endpoint.locator);
    let full = DeploymentCeiling::from_limits(&limits).expect("full ceiling fits");
    for contributor in [
        ByteContributor::ReceiveBufferBytes,
        ByteContributor::ReassemblyBytes,
        ByteContributor::BatchBytes,
        ByteContributor::MaxPendingLinks,
        ByteContributor::HostingRetainedQueries,
        ByteContributor::ProofBytes,
        ByteContributor::TokenBytes,
        ByteContributor::Mailbox,
        ByteContributor::InputBytes,
        ByteContributor::Nesting,
        ByteContributor::ParserStates,
        ByteContributor::HostInFlight,
    ] {
        let omitted =
            DeploymentCeiling::derive(&limits, Some(contributor)).expect("omitted ceiling fits");
        assert!(
            omitted.buffer_bytes < full.buffer_bytes,
            "omitting {contributor:?} must strictly lower buffer_bytes ({} vs {})",
            omitted.buffer_bytes,
            full.buffer_bytes
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sessions_limit_enforces_at_capacity_and_refuses_over_capacity() {
    timeout(SCENARIO_DEADLINE, async {
        let endpoint = fresh_listen_endpoint();
        let ceiling =
            DeploymentCeiling::from_limits(&limits_for_limit(Limit::Sessions, &endpoint.locator))
                .expect("sessions ceiling fits");
        assert_eq!(ceiling.links, BOUND.get());

        let at_cap = exercise_link_limit(
            Limit::Sessions,
            offered(ceiling.links, Load::AtCapacity).expect("at-capacity fits"),
        )
        .await;
        assert_eq!(
            at_cap,
            LinkOutcome {
                admitted: ceiling.links,
                refused: 0,
            }
        );

        let over_cap = exercise_link_limit(
            Limit::Sessions,
            offered(ceiling.links, Load::OverCapacity).expect("over-capacity fits"),
        )
        .await;
        assert_eq!(
            over_cap,
            LinkOutcome {
                admitted: ceiling.links,
                refused: 1,
            }
        );
    })
    .await
    .expect("sessions limit test finishes within deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_connections_limit_enforces_at_capacity_and_refuses_over_capacity() {
    timeout(SCENARIO_DEADLINE, async {
        let endpoint = fresh_listen_endpoint();
        let ceiling = DeploymentCeiling::from_limits(&limits_for_limit(
            Limit::TlsConnections,
            &endpoint.locator,
        ))
        .expect("tls connections ceiling fits");
        assert_eq!(ceiling.links, BOUND.get());

        let at_cap = exercise_link_limit(
            Limit::TlsConnections,
            offered(ceiling.links, Load::AtCapacity).expect("at-capacity fits"),
        )
        .await;
        assert_eq!(
            at_cap,
            LinkOutcome {
                admitted: ceiling.links,
                refused: 0,
            }
        );

        let over_cap = exercise_link_limit(
            Limit::TlsConnections,
            offered(ceiling.links, Load::OverCapacity).expect("over-capacity fits"),
        )
        .await;
        assert_eq!(
            over_cap,
            LinkOutcome {
                admitted: ceiling.links,
                refused: 1,
            }
        );
    })
    .await
    .expect("tls connections limit test finishes within deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calling_queries_limit_enforces_at_capacity_and_refuses_over_capacity() {
    timeout(SCENARIO_DEADLINE, async {
        let endpoint = fresh_listen_endpoint();
        let ceiling = DeploymentCeiling::from_limits(&limits_for_limit(
            Limit::CallingQueries,
            &endpoint.locator,
        ))
        .expect("calling queries ceiling fits");
        assert_eq!(ceiling.queries, BOUND.get());

        let at_cap = exercise_query_limit(Limit::CallingQueries, ceiling.queries, 0).await;
        assert_eq!(
            at_cap,
            QueryOutcome {
                succeeded: ceiling.queries,
                refused_transport: 0,
                uncertain_no_reply: 0,
            }
        );

        let over_cap = exercise_query_limit(Limit::CallingQueries, ceiling.queries, 1).await;
        assert_eq!(
            over_cap,
            QueryOutcome {
                succeeded: ceiling.queries,
                refused_transport: 1,
                uncertain_no_reply: 0,
            }
        );
    })
    .await
    .expect("calling queries limit test finishes within deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_in_flight_limit_enforces_at_capacity_and_drops_over_capacity_as_uncertain() {
    timeout(SCENARIO_DEADLINE, async {
        let endpoint = fresh_listen_endpoint();
        let ceiling = DeploymentCeiling::from_limits(&limits_for_limit(
            Limit::HostInFlight,
            &endpoint.locator,
        ))
        .expect("host in-flight ceiling fits");
        assert_eq!(ceiling.host_in_flight, HOST_ROUTE_IN_FLIGHT.get());
        assert_eq!(ceiling.queries, HOST_ROUTE_IN_FLIGHT.get());

        let at_cap = exercise_query_limit(Limit::HostInFlight, ceiling.host_in_flight, 0).await;
        assert_eq!(
            at_cap,
            QueryOutcome {
                succeeded: ceiling.host_in_flight,
                refused_transport: 0,
                uncertain_no_reply: 0,
            }
        );

        let over_cap = exercise_query_limit(Limit::HostInFlight, ceiling.host_in_flight, 1).await;
        assert_eq!(
            over_cap,
            QueryOutcome {
                succeeded: ceiling.host_in_flight,
                refused_transport: 0,
                uncertain_no_reply: 1,
            }
        );
    })
    .await
    .expect("host in-flight limit test finishes within deadline");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_input_bytes_limit_enforces_exact_at_capacity_and_refuses_over_capacity() {
    timeout(SCENARIO_DEADLINE, async {
        let endpoint = fresh_listen_endpoint();
        let ceiling = DeploymentCeiling::from_limits(&limits_for_limit(
            Limit::WireInputBytes,
            &endpoint.locator,
        ))
        .expect("wire input ceiling fits");
        assert_eq!(ceiling.input_bytes, WIRE_INPUT_BOUND.get());

        let at_cap = exercise_wire_input_bytes(
            offered(ceiling.input_bytes, Load::AtCapacity).expect("at-capacity fits"),
        )
        .await;
        match at_cap {
            WireOutcome::Accepted {
                payload_len,
                protected_len,
            } => {
                assert!(payload_len > 0);
                assert_eq!(protected_len, ceiling.input_bytes);
            }
            WireOutcome::RefusedInputBytes => {
                panic!("exact ceiling.input_bytes payload must be accepted")
            }
        }

        let over_cap = exercise_wire_input_bytes(
            offered(ceiling.input_bytes, Load::OverCapacity).expect("over-capacity fits"),
        )
        .await;
        assert_eq!(over_cap, WireOutcome::RefusedInputBytes);
    })
    .await
    .expect("wire input bytes limit test finishes within deadline");
}

/// Defect inversion (Design §4a Part (a)): omitting any enforced limit from
/// `DeploymentCeiling` overestimates capacity so driving the live `App` at the
/// mis-derived `AtCapacity` load breaks the zero-refusal/zero-uncertainty oracle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn omitting_any_enforced_limit_breaks_the_live_deployment_oracle() {
    timeout(Duration::from_secs(60), async {
        let endpoint = fresh_listen_endpoint();

        // 1. Omitting `hosting.max_sessions`
        let sessions_limits = limits_for_limit(Limit::Sessions, &endpoint.locator);
        let true_sessions = DeploymentCeiling::from_limits(&sessions_limits).expect("fits");
        let omitted_sessions =
            DeploymentCeiling::omitting_enforced(&sessions_limits, Limit::Sessions).expect("fits");
        assert!(omitted_sessions.links > true_sessions.links);
        let observed = exercise_link_limit(Limit::Sessions, omitted_sessions.links).await;
        assert!(
            observed.refused > 0,
            "omitting max_sessions must break the AtCapacity link oracle: {observed:?}"
        );

        // 2. Omitting `hosting.max_tls_connections`
        let tls_limits = limits_for_limit(Limit::TlsConnections, &endpoint.locator);
        let true_tls = DeploymentCeiling::from_limits(&tls_limits).expect("fits");
        let omitted_tls =
            DeploymentCeiling::omitting_enforced(&tls_limits, Limit::TlsConnections).expect("fits");
        assert!(omitted_tls.links > true_tls.links);
        let observed = exercise_link_limit(Limit::TlsConnections, omitted_tls.links).await;
        assert!(
            observed.refused > 0,
            "omitting max_tls_connections must break the AtCapacity link oracle: {observed:?}"
        );

        // 3. Omitting `calling.max_retained_queries`
        let query_limits = limits_for_limit(Limit::CallingQueries, &endpoint.locator);
        let true_queries = DeploymentCeiling::from_limits(&query_limits).expect("fits");
        let omitted_queries =
            DeploymentCeiling::omitting_enforced(&query_limits, Limit::CallingQueries)
                .expect("fits");
        assert!(omitted_queries.queries > true_queries.queries);
        let extra = omitted_queries
            .queries
            .checked_sub(true_queries.queries)
            .expect("omitted exceeds true")
            .min(1);
        let observed =
            exercise_query_limit(Limit::CallingQueries, true_queries.queries, extra).await;
        assert!(
            observed.refused_transport > 0,
            "omitting calling.max_retained_queries must break the AtCapacity oracle: {observed:?}"
        );

        // 4. Omitting `host_in_flight`
        let host_limits = limits_for_limit(Limit::HostInFlight, &endpoint.locator);
        let true_host = DeploymentCeiling::from_limits(&host_limits).expect("fits");
        let omitted_host =
            DeploymentCeiling::omitting_enforced(&host_limits, Limit::HostInFlight).expect("fits");
        assert!(omitted_host.host_in_flight > true_host.host_in_flight);
        assert!(omitted_host.queries > true_host.queries);
        let extra = omitted_host
            .host_in_flight
            .checked_sub(true_host.host_in_flight)
            .expect("omitted exceeds true")
            .min(1);
        let observed =
            exercise_query_limit(Limit::HostInFlight, true_host.host_in_flight, extra).await;
        assert!(
            observed.uncertain_no_reply > 0,
            "omitting host_in_flight must break the AtCapacity oracle: {observed:?}"
        );

        // 5. Omitting `wire.input_bytes`
        let wire_limits = limits_for_limit(Limit::WireInputBytes, &endpoint.locator);
        let true_wire = DeploymentCeiling::from_limits(&wire_limits).expect("fits");
        let omitted_wire =
            DeploymentCeiling::omitting_enforced(&wire_limits, Limit::WireInputBytes)
                .expect("fits");
        assert!(omitted_wire.input_bytes > true_wire.input_bytes);
        let observed = exercise_wire_input_bytes(omitted_wire.input_bytes).await;
        assert_eq!(
            observed,
            WireOutcome::RefusedInputBytes,
            "omitting wire.input_bytes must break the AtCapacity wire oracle"
        );
    })
    .await
    .expect("enforced limit omission inversions finish within deadline");
}

async fn run_single_whole_deployment_envelope_check() {
    let _profiler = dhat::Profiler::builder().testing().build();
    let ceiling = timeout(SCENARIO_DEADLINE, run_whole_deployment_at_capacity_round())
        .await
        .expect("whole-deployment at-capacity scenario finishes within deadline");
    let stats = dhat::HeapStats::get();
    println!(
        "whole-deployment peak heap: max_bytes={} curr_bytes={} ceiling_buffer_bytes={}",
        stats.max_bytes, stats.curr_bytes, ceiling.buffer_bytes
    );
    assert!(
        stats.max_bytes <= ceiling.buffer_bytes,
        "peak deployment heap ({}) must fit inside DeploymentCeiling::buffer_bytes ({})",
        stats.max_bytes,
        ceiling.buffer_bytes
    );
}

async fn run_whole_deployment_plateau_check() {
    let _profiler = dhat::Profiler::builder().testing().build();
    let ceiling_slot = Arc::new(Mutex::new(None));
    let slot_for_rounds = Arc::clone(&ceiling_slot);
    batches(&PLATEAU_SCHEDULE, async move |rounds| {
        for _ in 0..rounds {
            let ceiling = timeout(SCENARIO_DEADLINE, run_whole_deployment_at_capacity_round())
                .await
                .expect("plateau round finishes within deadline");
            let mut guard = slot_for_rounds
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = Some(ceiling);
        }
    })
    .await
    .unwrap_or_else(|residue| {
        panic!(
            "whole-deployment workload left resources behind: baseline={:?} observed={:?}",
            residue.baseline, residue.observed
        )
    });
    let ceiling = {
        let guard = ceiling_slot.lock().unwrap_or_else(PoisonError::into_inner);
        guard.expect("at least one plateau round recorded its ceiling")
    };
    let stats = dhat::HeapStats::get();
    println!(
        "whole-deployment plateau peak heap: max_bytes={} curr_bytes={} ceiling_buffer_bytes={}",
        stats.max_bytes, stats.curr_bytes, ceiling.buffer_bytes
    );
    assert!(
        stats.max_bytes <= ceiling.buffer_bytes,
        "plateau peak deployment heap ({}) must fit inside DeploymentCeiling::buffer_bytes ({})",
        stats.max_bytes,
        ceiling.buffer_bytes
    );
}

isolated_baseline!(
    whole_deployment_at_capacity_holds_backpressure_unconsumed_replies_and_retiring_tls_links,
    run_single_whole_deployment_envelope_check()
);

isolated_baseline!(
    whole_deployment_at_capacity_returns_to_heap_and_descriptor_baseline,
    run_whole_deployment_plateau_check()
);
