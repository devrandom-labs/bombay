//! Live campaign child roles (`#486` Decisions 1 and 6): a router child rendering
//! [`RouterPolicy`] into Zenoh `access_control` behind the `RouterReady` barrier, a
//! client-mode caller, and a client-mode host whose identity is wrapped in
//! [`RecordingHostIdentity`] so unanswered inbound refusals become typed evidence.

use core::future::Future;
use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU8, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::env::{self, VarError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use behavior_actors::StopOnShutdown;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, sleep, timeout};
use zenoh_config::Config;

use crate::actors::ActorExt as _;
use crate::application::calls;
use crate::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol, User,
};
#[cfg(test)]
use crate::ports::identity::InvalidEvidence;
use crate::ports::identity::{
    AdvertisedProtocol, AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession,
    DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingRefusal, IdentityAssurance,
    NodeAdvertisement, NodeAid, OperationPermission, PrincipalAid, ProtectionInput, ProtocolName,
    RequestBinding, RouteCacheConfig, RuntimeSessionId, TenantId, VerificationContext,
    VerificationFailure, VerificationInput,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName, TopicPublicationBinding};
use crate::remote::{
    CallOutput, ConfiguredIdentity, DispatchError, InboundCall, OperationMutability, RemoteActor,
    RemoteProtocol, RemoteRef,
};
use crate::remote_adapter::envelope::decode_request;
use crate::remote_adapter::mesh::node_key;
use crate::remote_adapter::{
    DiscoveryPublishPhase, ExpectedEpoch, MeshIdentity, Network, OwnedResponderAuthority,
    OwnershipEpoch, PlacedSessionEnd, QueryLimits, ResponderGrantRefusal, TransportSession,
    actor_key, json as wire_json,
};
use crate::terminal::RetiredActor;
use crate::{
    ActorFailureAssessment, ActorRef, App, ExternalActor, LocalCallError, LocalClient, MailAddr,
    MailboxCapacity, RegisteredActor, RetirementAssessment, RunningApp, TrySendError,
};

#[cfg(feature = "durable")]
mod ledger;
#[cfg(feature = "durable")]
mod quarantine;

#[cfg(feature = "durable")]
pub(super) use ledger::{LedgerHostLaunch, ledger_host_routes, open_store};
#[cfg(feature = "durable")]
pub(super) use quarantine::{SubjectHostLaunch, subject_host_routes};

use super::super::peer::{
    CALLER_AID, HOST_AID, HostPolicy, ParityCallerIdentity, ParityHostIdentity, ProofMode,
    SiblingParityCounter, emit_line, endpoints_for, host_identity, parity_deployment, parse_aid,
    roots_for, spawn_stdin_lines,
};
#[cfg(feature = "durable")]
use super::credit_jobs::LedgerDrain;
#[cfg(feature = "durable")]
use super::durable_evidence::{Credit, DirectCredit, QuarantineCause, StoppedCredit};
#[cfg(feature = "durable")]
use super::durable_sim::LedgerReply;
use super::fault::{AclBlock, AclDirection, RestrictedAcl, RouterPolicy};
#[cfg(feature = "durable")]
use super::law::WakeSubject;
use super::law::{
    AttemptOrigin, CallId, CallerOutcome, CampaignMethod, HostRefusal, PreSendRefusal,
    classify_remote_call,
};
#[cfg(feature = "durable")]
use super::wake_subjects::WakeDrain;
use super::{HostRetirement, HostShutdown};

pub(super) const ENV_ROLE: &str = "BOMBAY_CAMPAIGN_ROLE";
pub(super) const ENV_ADDR: &str = "BOMBAY_CAMPAIGN_ADDR";
pub(super) const ENV_CERTS: &str = "BOMBAY_CAMPAIGN_CERTS";
pub(super) const LINE_PREFIX: &str = "BOMBAY_CAMPAIGN_LINE:";

/// Campaign calls during cuts settle by this deadline; dropped requests are honest `Uncertain`.
const CAMPAIGN_CALL_TIMEOUT: Duration = Duration::from_secs(2);
/// Forged requests are always dropped unanswered by the host, so they never need longer.
const FORGED_CALL_TIMEOUT: Duration = Duration::from_millis(600);
/// The post-heal recovery probe must complete, so it tolerates a loaded CI host.
const RECOVERY_CALL_TIMEOUT: Duration = Duration::from_secs(20);
/// Bounded by the orchestrator's 30 s per-line wait so a stuck child reports its own cause.
const CHILD_PHASE_BOUND: Duration = Duration::from_secs(25);
/// The caller's burst has settled before the gate is released, so its first call applied long ago.
/// Far below the orchestrator's 30 s line wait, so the release after a stalled hold still answers.
const HOLD_APPLY_BOUND: Duration = Duration::from_secs(10);
/// One discovery push reaches a subscribed caller well within this window.
const PUSH_CONVERGENCE_BOUND: Duration = Duration::from_secs(3);
/// Longer than any campaign run, because a cached route that expires is pulled again and would
/// hide a push that never arrives. The host advertises it and the caller, which clamps every
/// advertised TTL to its own maximum, accepts it.
const CAMPAIGN_ROUTE_TTL_MILLIS: NonZeroU64 =
    const { NonZeroU64::new(3_600_000).expect("positive campaign route ttl") };
const POLL: Duration = Duration::from_millis(25);
const ROUTER_BIND_ATTEMPTS: u8 = 40;

/// Host launch parameters carried across restarts so generation and schema version persist.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct HostLaunch {
    pub(super) generation: u8,
    pub(super) initial_schema_version: NonZeroU64,
}

/// Live campaign roles; `Standby` and `Authority` land with the placement steps (`4a`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CampaignRole {
    Router(RouterPolicy),
    Caller,
    Host(HostLaunch),
    /// C-05: a caller whose origin ledger lives in this `FjallStore` directory.
    #[cfg(feature = "durable")]
    LedgerCaller(PathBuf),
    #[cfg(feature = "durable")]
    LedgerHost(LedgerHostLaunch),
    /// C-06: a caller without a store of its own.
    #[cfg(feature = "durable")]
    SubjectCaller,
    #[cfg(feature = "durable")]
    SubjectHost(SubjectHostLaunch),
}

/// Emitted by every peer child right after `App::start()`; `runtime_id` is the mesh
/// session's `ZenohId`, so it is also the peer's only router ACL subject.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CampaignPeerReady {
    pub(super) pid: u32,
    pub(super) node_aid: String,
    pub(super) runtime_id: String,
    pub(super) zids: Vec<String>,
}

/// Emitted by the router child once every expected peer is connected and every expected
/// host route is matched by a querier.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RouterReady {
    pub(super) router_pid: u32,
    pub(super) connected_zids: Vec<String>,
}

/// Expected connected peers and declared routes the router must observe before `RouterReady`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct RouterAwait {
    pub(super) zids: Vec<String>,
    pub(super) routes: Vec<String>,
}

/// One mutating effect the host's counter applied, keyed by the caller-chosen [`CallId`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct HostApply {
    pub(super) call: CallId,
    pub(super) value: u64,
}

/// One inbound request the host refused before any actor ran.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct HostObservedRefusal {
    pub(super) call: CallId,
    pub(super) kind: HostRefusal,
}

/// Caller-side settlement of one [`LiveCall`].
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct CallerSettlement {
    pub(super) call: CallId,
    pub(super) outcome: CallerOutcome,
}

/// Deadline class of one caller call.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CallBudget {
    Campaign,
    Recovery,
}

/// Whether a saturated mailbox leaves the counter running or retires it after the first apply.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum SaturateMode {
    StayRunning,
    StopAfterFirst,
}

/// One caller call against the host's counter (or, for `AbsentActor`, an unexposed protocol).
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LiveCall {
    pub(super) call: CallId,
    pub(super) method: CampaignMethod,
    pub(super) origin: AttemptOrigin,
    pub(super) budget: CallBudget,
    pub(super) schema_version: NonZeroU64,
}

/// Every control line a campaign child writes to stdout.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CampaignLine {
    PeerReady(CampaignPeerReady),
    RouterListening {
        router_pid: u32,
    },
    RouterReady(RouterReady),
    Applied(HostApply),
    Refused(HostObservedRefusal),
    Settled(CallerSettlement),
    BatchSettled(Vec<CallerSettlement>),
    RouteWarm,
    /// The caller's last warm-up read settled with this outcome instead of completing.
    RouteCold(CallerOutcome),
    GateReleased {
        held_applies: u64,
    },
    /// The gate opened, but no held call had applied within `HOLD_APPLY_BOUND`.
    GateStalled,
    ShutdownComplete(HostShutdown),
    Synced,
    #[cfg(feature = "durable")]
    DurableCommitted(CallId),
    #[cfg(feature = "durable")]
    JobsDrained(LedgerDrain),
    #[cfg(feature = "durable")]
    SettledRead(SettledRead),
    /// The calls that the recipient ledger has settled.
    #[cfg(feature = "durable")]
    LedgerSettled(Vec<CallId>),
    /// C-06: the ledger itself refused this credit.
    #[cfg(feature = "durable")]
    Quarantined(QuarantinedCredit),
    #[cfg(feature = "durable")]
    CreditStopped(StoppedCredit),
    #[cfg(feature = "durable")]
    DirectSettled(DirectSettlement),
    #[cfg(feature = "durable")]
    WakesDrained(WakeDrain),
}

/// One direct credit that a quarantined ledger refused on the host.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct QuarantinedCredit {
    pub(super) call: CallId,
    pub(super) subject: WakeSubject,
    pub(super) cause: QuarantineCause,
}

/// The signed reply that the caller read for one direct credit, or why it read none.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DirectSettlement {
    pub(super) call: CallId,
    pub(super) reply: Result<LedgerReply, CallerOutcome>,
}

/// What the caller learned when it asked the recipient ledger for the total after `call`.
#[cfg(feature = "durable")]
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct SettledRead {
    pub(super) call: CallId,
    pub(super) read: Result<Option<u64>, CallerOutcome>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveRouterCommand {
    AwaitPeers(RouterAwait),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveCallerCommand {
    Call(LiveCall),
    CallBatch(Vec<LiveCall>),
    WarmRoute {
        schema_version: NonZeroU64,
    },
    /// C-05: commit the credit, whose event is its job; nothing is relayed yet.
    #[cfg(feature = "durable")]
    CommitDurable(Credit),
    /// C-05: run one relay cycle at this authority time.
    #[cfg(feature = "durable")]
    DrainJobs {
        now_ms: u64,
    },
    #[cfg(feature = "durable")]
    ReadSettled {
        call: CallId,
        budget: CallBudget,
    },
    /// C-06: credit one persisted ledger without the queue.
    #[cfg(feature = "durable")]
    CallDirect {
        direct: DirectCredit,
        budget: CallBudget,
    },
}

/// Restart is never a peer command: the orchestrator SIGKILLs and respawns the child.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LiveHostCommand {
    Revoke,
    RestoreGrant,
    SaturateMailbox(SaturateMode),
    ReleaseGate,
    Shutdown,
    SetSchemaVersion(NonZeroU64),
    Report,
    #[cfg(feature = "durable")]
    ReportLedger,
    #[cfg(feature = "durable")]
    RepublishDiscovery,
    /// C-06: run one wake cycle at this authority time.
    #[cfg(feature = "durable")]
    DrainWakes {
        subject: WakeSubject,
        now_ms: u64,
    },
}

// ---------------------------------------------------------------------------
// Host counter (pure Behavior + bounded mailbox) and refusal-recording identity
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
enum CallerGrant {
    Authorized = 0,
    Revoked = 1,
}

impl CallerGrant {
    fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Authorized,
            1 => Self::Revoked,
            other => panic!("invalid CallerGrant tag {other}"),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GateMode {
    Open,
    HoldStayRunning,
    HoldStopAfterFirst,
}

/// Gate token blocking the counter actor while the gate channel is prefilled.
#[derive(Clone, Copy, Debug)]
struct CampaignGateToken;

#[derive(Clone, Copy, Debug)]
struct CounterReply {
    local_id: u64,
    value: u64,
    applied_count: u64,
}

#[derive(Clone, Copy, Debug)]
struct AppliedOutcome {
    apply: HostApply,
    applied_count: u64,
}

type AppliedOutcomeProtocol = MessageProtocol<MailAddr, AppliedOutcome>;
type CampaignGateProtocol = MessageProtocol<MailAddr, CampaignGateToken>;
type ReplyOutcomeProtocol = MessageProtocol<MailAddr, CounterReply>;

enum CounterMessage {
    Increment {
        call: CallId,
        local_id: u64,
        by: u64,
        hold: GateMode,
        unread: Option<oneshot::Sender<LocalCallError>>,
    },
    Value {
        local_id: u64,
        unread: Option<oneshot::Sender<LocalCallError>>,
    },
}

struct GatedCampaignCounter {
    value: u64,
    applied_count: u64,
    applied: EstablishedRecipient<AppliedOutcomeProtocol>,
    gate: EstablishedRecipient<CampaignGateProtocol>,
    replies: EstablishedRecipient<ReplyOutcomeProtocol>,
}

#[bombay::actor(sends = {
    applied: Vec<EstablishedDelivery<AppliedOutcomeProtocol>>,
    gate: Vec<EstablishedDelivery<CampaignGateProtocol>>,
    replies: Vec<EstablishedDelivery<ReplyOutcomeProtocol>>,
})]
impl GatedCampaignCounter {
    fn receive(&mut self, message: CounterMessage) -> BehaviorActed<Self> {
        match message {
            CounterMessage::Increment {
                call,
                local_id,
                by,
                hold,
                unread,
            } => {
                drop(unread);
                self.value = self
                    .value
                    .checked_add(by)
                    .expect("campaign counter stays below u64::MAX");
                self.applied_count = self
                    .applied_count
                    .checked_add(1)
                    .expect("campaign apply count stays below u64::MAX");
                let base = match hold {
                    GateMode::Open | GateMode::HoldStayRunning => Actions::cont(),
                    GateMode::HoldStopAfterFirst => Actions::stop(),
                };
                let actions = base.send_applied(EstablishedDelivery::new(
                    self.applied.clone(),
                    AppliedOutcome {
                        apply: HostApply {
                            call,
                            value: self.value,
                        },
                        applied_count: self.applied_count,
                    },
                ));
                let actions = if hold == GateMode::Open {
                    actions
                } else {
                    actions.send_gate(EstablishedDelivery::new(
                        self.gate.clone(),
                        CampaignGateToken,
                    ))
                };
                Ok(actions.send_replies(EstablishedDelivery::new(
                    self.replies.clone(),
                    CounterReply {
                        local_id,
                        value: self.value,
                        applied_count: self.applied_count,
                    },
                )))
            }
            CounterMessage::Value { local_id, unread } => {
                drop(unread);
                Ok(Actions::cont().send_replies(EstablishedDelivery::new(
                    self.replies.clone(),
                    CounterReply {
                        local_id,
                        value: self.value,
                        applied_count: self.applied_count,
                    },
                )))
            }
        }
    }
}

struct HostedCampaignCounter(GatedCampaignCounter);

impl RegisteredActor for HostedCampaignCounter {
    type Behavior = StopOnShutdown<GatedCampaignCounter>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.stop_on_shutdown()
    }

    fn settle_unread(unread: &mut Vec<User<MailAddr, CounterMessage>>) {
        for envelope in unread {
            let (CounterMessage::Increment { unread, .. } | CounterMessage::Value { unread, .. }) =
                &mut envelope.message;
            if let Some(tx) = unread.take() {
                let _sent = tx.send(LocalCallError::Unread);
            }
        }
    }
}

/// One lock covers the gate mode and the send that carries it, so once the gate opens no held
/// increment can still enter the mailbox.
struct GatedIngress {
    gate_mode: GateMode,
    actor: ExternalActor<CampaignGateProtocol>,
}

/// Process-local host dispatch state initialized once in [`run_host`].
struct HostDispatchContext {
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    ingress: Mutex<GatedIngress>,
    next_local_id: core::sync::atomic::AtomicU64,
    replies: Mutex<BTreeMap<u64, oneshot::Sender<CounterReply>>>,
    applied_rx: watch::Receiver<u64>,
}

impl HostDispatchContext {
    fn allocate_local_call_id(&self) -> u64 {
        self.next_local_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_reply(&self, local_id: u64) -> oneshot::Receiver<CounterReply> {
        let (tx, rx) = oneshot::channel();
        let mut map = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
        map.insert(local_id, tx);
        rx
    }

    fn remove_reply(&self, local_id: u64) {
        let mut map = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
        map.remove(&local_id);
    }

    fn deliver_reply(&self, reply: CounterReply) {
        let sender = {
            let mut map = self.replies.lock().unwrap_or_else(PoisonError::into_inner);
            map.remove(&reply.local_id)
        };
        if let Some(tx) = sender {
            let _sent = tx.send(reply);
        }
    }

    /// Await the counter's reply, or the refusal a retiring counter settles for an unread message.
    async fn await_reply(
        &self,
        local_id: u64,
        mut reply: oneshot::Receiver<CounterReply>,
        unread: oneshot::Receiver<LocalCallError>,
    ) -> Result<CounterReply, DispatchError> {
        let answered = tokio::select! {
            answered = &mut reply => answered,
            unsettled = unread => match unsettled {
                Ok(refusal) => {
                    self.remove_reply(local_id);
                    return Err(DispatchError::Local(refusal));
                }
                Err(_read_by_actor) => reply.await,
            },
        };
        answered.map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))
    }

    fn record_refusal(&self, call: CallId, kind: HostRefusal) {
        let mut guard = self.observed.lock().unwrap_or_else(PoisonError::into_inner);
        guard.push(CampaignLine::Refused(HostObservedRefusal { call, kind }));
    }

    fn set_gate_mode(&self, mode: GateMode) {
        let mut ingress = self.ingress.lock().unwrap_or_else(PoisonError::into_inner);
        ingress.gate_mode = mode;
    }

    async fn wait_applied(&self, count: u64) {
        let mut rx = self.applied_rx.clone();
        while *rx.borrow() < count {
            rx.changed().await.expect("applied outcome watch live");
        }
    }
}

static HOST_CONTEXT: OnceLock<Arc<HostDispatchContext>> = OnceLock::new();

fn host_context() -> &'static Arc<HostDispatchContext> {
    HOST_CONTEXT
        .get()
        .expect("campaign host dispatch context initialized before App::start")
}

async fn dispatch_hosted_increment(
    actor: &ActorRef<HostedCampaignCounter>,
    call: InboundCall,
) -> Result<CallOutput, DispatchError> {
    let (call_id, by): (CallId, u64) = call.arguments().map_err(DispatchError::Arguments)?;
    let ctx = host_context();
    let local_id = ctx.allocate_local_call_id();
    let reply_rx = ctx.register_reply(local_id);
    let (unread_tx, unread_rx) = oneshot::channel();
    let recipient = calls::local(actor)
        .recipient()
        .expect("hosted campaign counter is a single actor");
    let send_result = {
        let ingress = ctx.ingress.lock().unwrap_or_else(PoisonError::into_inner);
        let message = CounterMessage::Increment {
            call: call_id,
            local_id,
            by,
            hold: ingress.gate_mode,
            unread: Some(unread_tx),
        };
        ingress.actor.try_send(&recipient, message)
    };
    match send_result {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            ctx.remove_reply(local_id);
            ctx.record_refusal(call_id, HostRefusal::Saturated);
            return Err(DispatchError::Local(LocalCallError::Closed));
        }
        Err(TrySendError::Closed(_)) => {
            ctx.remove_reply(local_id);
            return Err(DispatchError::Local(LocalCallError::Closed));
        }
    }
    let reply = ctx.await_reply(local_id, reply_rx, unread_rx).await?;
    CallOutput::encode(&reply.value).map_err(DispatchError::Output)
}

impl RemoteProtocol for HostedCampaignCounter {
    const PROTOCOL: &'static str = <CampaignCounter as RemoteProtocol>::PROTOCOL;
    const SCHEMA_VERSION: NonZeroU64 = <CampaignCounter as RemoteProtocol>::SCHEMA_VERSION;
    type RemoteClient<Id: MeshIdentity> = <CampaignCounter as RemoteProtocol>::RemoteClient<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        <CampaignCounter as RemoteProtocol>::operation_permission(method)
    }

    fn operation_mutability(method: &str) -> Option<OperationMutability> {
        <CampaignCounter as RemoteProtocol>::operation_mutability(method)
    }
}

impl RemoteActor for HostedCampaignCounter {
    async fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        match call.method() {
            "increment" => dispatch_hosted_increment(actor, call).await,
            "value" => {
                let ctx = host_context();
                let local_id = ctx.allocate_local_call_id();
                let reply_rx = ctx.register_reply(local_id);
                let (unread_tx, unread_rx) = oneshot::channel();
                let sent = calls::local(actor)
                    .send(CounterMessage::Value {
                        local_id,
                        unread: Some(unread_tx),
                    })
                    .await;
                if let Err(error) = sent {
                    ctx.remove_reply(local_id);
                    return Err(error.into());
                }
                let reply = ctx.await_reply(local_id, reply_rx, unread_rx).await?;
                CallOutput::encode(&reply.value).map_err(DispatchError::Output)
            }
            other => Err(DispatchError::UnknownMethod(other.into())),
        }
    }
}

/// Caller-side remote protocol definition mirroring [`HostedCampaignCounter`].
#[derive(Clone, Debug, Default)]
struct CampaignCounter {
    value: u64,
}

#[bombay::actor(remote)]
impl CampaignCounter {
    fn increment(&mut self, call: CallId, by: u64) -> u64 {
        let _ = call;
        self.value = self
            .value
            .checked_add(by)
            .expect("campaign counter stays below u64::MAX");
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

/// Test-only host identity capturing `HostRefusal::Unverified` (on `Invalid`) and
/// `HostRefusal::VerificationInconclusive` (on `Stale`/`Unavailable`) from
/// `MeshIdentity::verify` with zero edits to `src/remote/exposure.rs`.
///
/// Four methods replace or extend `inner`'s answer: `authorize_inbound` enforces the dynamic
/// `CallerGrant`, `advertisable_protocols` advertises the dynamic `schema_version`,
/// `discovery_ttl_millis` outlasts the run, and `discovery_epoch` fences a volatile `inner` with
/// this process generation, so a restarted host supersedes its cached advertisement. Hosting
/// admission stays `inner`'s own, and every other method, defaults included, forwards explicitly.
struct RecordingHostIdentity<Inner: MeshIdentity> {
    inner: Inner,
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    generation: NonZeroU64,
    caller_grant: Arc<AtomicU8>,
    schema_version: Arc<core::sync::atomic::AtomicU64>,
}

/// Only a definitive `Invalid` verdict proves a forged request; `Stale` and `Unavailable`
/// refuse it without proving anything about its proof.
const fn verification_refusal<Cause>(failure: &VerificationFailure<Cause>) -> HostRefusal {
    match failure {
        VerificationFailure::Invalid(_) => HostRefusal::Unverified,
        VerificationFailure::Stale(_) | VerificationFailure::Unavailable(_) => {
            HostRefusal::VerificationInconclusive
        }
    }
}

/// The campaign `CallId` carried in a decoded `CampaignCounter::increment` request, if any.
fn campaign_call_id(protected: &[u8]) -> Option<CallId> {
    let decoded = decode_request(protected).ok()?;
    if decoded.binding.scope.protocol.as_str() != <CampaignCounter as RemoteProtocol>::PROTOCOL {
        return None;
    }
    let (call, _by): (CallId, u64) = serde_json::from_value(decoded.arguments.into_json()?).ok()?;
    Some(call)
}

impl<Inner: MeshIdentity> MeshIdentity for RecordingHostIdentity<Inner> {
    type Error = Inner::Error;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn principal(&self) -> PrincipalAid {
        self.inner.principal()
    }

    fn grant_issuer(&self, target: &NodeAid, protocol: &ProtocolName) -> PrincipalAid {
        self.inner.grant_issuer(target, protocol)
    }

    fn authority_revision(&self, target: &NodeAid, protocol: &ProtocolName) -> u64 {
        self.inner.authority_revision(target, protocol)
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

    fn wire_limits(&self) -> wire_json::Limits {
        self.inner.wire_limits()
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        self.inner.protect(input)
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>> {
        let verdict = self.inner.verify(input).await;
        if let Err(failure) = &verdict
            && matches!(input.context, VerificationContext::InboundRequest { .. })
            && let Some(call) = campaign_call_id(input.protected)
        {
            self.observed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(CampaignLine::Refused(HostObservedRefusal {
                    call,
                    kind: verification_refusal(failure),
                }));
        }
        verdict
    }

    fn authorize_inbound(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if CallerGrant::from_u8(self.caller_grant.load(Ordering::Acquire)) == CallerGrant::Revoked {
            return Err(AuthorizationDenial::Forbidden);
        }
        self.inner.authorize_inbound(claims, request)
    }

    fn authorize_forwarding(
        &self,
        claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), ForwardingRefusal> {
        self.inner.authorize_forwarding(claims, request)
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        match self.inner.discovery_epoch() {
            DiscoveryEpoch::Volatile => DiscoveryEpoch::Fenced(self.generation),
            fenced @ DiscoveryEpoch::Fenced(_) => fenced,
        }
    }

    fn discovery_ttl_millis(&self) -> NonZeroU64 {
        CAMPAIGN_ROUTE_TTL_MILLIS
    }

    fn authority_time(&self) -> AuthorityTime {
        self.inner.authority_time()
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.inner.advertisement_expires_at()
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.inner.route_cache_config()
    }

    fn authorize_advertisement(
        &self,
        advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_advertisement(advertisement)
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }

    fn query_limits(&self) -> QueryLimits {
        self.inner.query_limits()
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        self.inner.authorize_hosting(binding, expected_epoch)
    }

    fn responder_authority(&self, request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        self.inner.responder_authority(request)
    }

    fn authorize_topic(&self, request: &TopicAuthorityRequest) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_topic(request)
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_topic_subscribe(subscriber, topic)
    }

    fn authorize_inbound_publication(
        &self,
        claims: &EvidenceClaims,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        self.inner.authorize_inbound_publication(claims, binding)
    }

    fn topic_grant_issuer(&self, topic: &TopicName) -> PrincipalAid {
        self.inner.topic_grant_issuer(topic)
    }

    fn topic_authority_revision(&self, topic: &TopicName) -> u64 {
        self.inner.topic_authority_revision(topic)
    }

    fn topic_publication_expires_at(&self, topic: &TopicName) -> AuthorityTime {
        self.inner.topic_publication_expires_at(topic)
    }

    fn topic_publication_epoch(&self) -> DiscoveryEpoch {
        self.inner.topic_publication_epoch()
    }

    fn prepare_placed_session<'a>(
        &'a self,
        runtime: &'a RuntimeSessionId,
        protocols: &'a [AdvertisedProtocol],
    ) -> impl Future<Output = Result<(), AuthorizationRefusal>> + Send + 'a {
        self.inner.prepare_placed_session(runtime, protocols)
    }

    fn abandon_placed_session(&self) -> impl Future<Output = ()> + Send + '_ {
        self.inner.abandon_placed_session()
    }

    fn end_placed_session(&self, end: PlacedSessionEnd) {
        self.inner.end_placed_session(end);
    }

    fn advertisable_protocols(
        &self,
        phase: DiscoveryPublishPhase,
        declared: Vec<AdvertisedProtocol>,
    ) -> Vec<AdvertisedProtocol> {
        let mut protocols = self.inner.advertisable_protocols(phase, declared);
        let version = NonZeroU64::new(self.schema_version.load(Ordering::Acquire))
            .expect("campaign schema version is nonzero");
        for advertised in &mut protocols {
            if advertised.protocol.as_str() == <CampaignCounter as RemoteProtocol>::PROTOCOL {
                advertised.schema_version = version;
            }
        }
        protocols
    }
}

/// The exact routes the host declares, its counter and its discovery pull queryable; the
/// router waits until both match before releasing any caller command.
#[must_use]
pub(super) fn host_routes() -> Vec<String> {
    let deployment = parity_deployment();
    let host = parse_aid(HOST_AID);
    vec![
        String::from(
            actor_key(
                &deployment,
                &host,
                <CampaignCounter as RemoteProtocol>::PROTOCOL,
            )
            .expect("valid campaign host counter route"),
        ),
        String::from(node_key(&deployment, &host).expect("valid campaign host discovery route")),
    ]
}

fn phase_deadline() -> Instant {
    Instant::now()
        .checked_add(CHILD_PHASE_BOUND)
        .expect("campaign phase deadline fits in Instant")
}

/// Whether one more poll plus a call bounded by `call_timeout` still settles before `deadline`.
fn another_call_fits(deadline: Instant, call_timeout: Duration) -> bool {
    call_timeout
        .checked_add(POLL)
        .and_then(|budget| Instant::now().checked_add(budget))
        .is_some_and(|settled_by| settled_by < deadline)
}

// ---------------------------------------------------------------------------
// Router ACL rendering
// ---------------------------------------------------------------------------

/// Render a [`RouterPolicy`] as the Zenoh `access_control` JSON block.
///
/// `Restricted` denies, per block, ingress `{query, put}` or egress `{reply, put}` on both
/// `bombay/v1/*/<target>/**` and `bombay/v1-disc/*/<target>` for the block's subject `ZenohId`s,
/// with `default_permission: allow` so every unnamed flow stays open.
#[must_use]
pub(super) fn render_access_control(policy: &RouterPolicy) -> Value {
    let RouterPolicy::Restricted(acl) = policy else {
        return json!({ "enabled": false, "default_permission": "allow" });
    };
    let mut rules = Vec::with_capacity(acl.rules().len());
    let mut subjects = Vec::with_capacity(acl.rules().len());
    let mut policies = Vec::with_capacity(acl.rules().len());
    for (index, block) in acl.rules().iter().enumerate() {
        rules.push(render_rule(index, block));
        subjects.push(json!({ "id": format!("subject{index}"), "zids": block.subject_zids }));
        policies.push(json!({
            "id": format!("policy{index}"),
            "rules": [format!("rule{index}")],
            "subjects": [format!("subject{index}")],
        }));
    }
    json!({
        "enabled": true,
        "default_permission": "allow",
        "rules": rules,
        "subjects": subjects,
        "policies": policies,
    })
}

fn render_rule(index: usize, block: &AclBlock) -> Value {
    let (messages, flow) = match block.direction {
        AclDirection::DenyIngress => (["query", "put"], "ingress"),
        AclDirection::DenyEgress => (["reply", "put"], "egress"),
    };
    json!({
        "id": format!("rule{index}"),
        "key_exprs": [
            format!("bombay/v1/*/{}/**", block.target_node_aid),
            format!("bombay/v1-disc/*/{}", block.target_node_aid),
        ],
        "messages": messages,
        "flows": [flow],
        "permission": "deny",
    })
}

// ---------------------------------------------------------------------------
// Child entrypoint
// ---------------------------------------------------------------------------

pub(super) async fn run_from_env() {
    let role_raw = match env::var(ENV_ROLE) {
        Ok(value) => value,
        Err(VarError::NotPresent) => return,
        Err(VarError::NotUnicode(raw)) => panic!("non-UTF8 {ENV_ROLE}: {}", raw.display()),
    };
    let role: CampaignRole = serde_json::from_str(&role_raw).expect("valid CampaignRole JSON");
    let addr = env::var(ENV_ADDR).expect("BOMBAY_CAMPAIGN_ADDR set");
    let certs = PathBuf::from(env::var(ENV_CERTS).expect("BOMBAY_CAMPAIGN_CERTS set"));
    match role {
        CampaignRole::Router(policy) => run_router(&policy, &addr, &certs).await,
        CampaignRole::Caller => run_caller(&addr, &certs).await,
        CampaignRole::Host(launch) => run_host(&addr, &certs, launch).await,
        #[cfg(feature = "durable")]
        CampaignRole::LedgerCaller(store) => ledger::run_caller(&addr, &certs, &store).await,
        #[cfg(feature = "durable")]
        CampaignRole::LedgerHost(launch) => ledger::run_host(&addr, &certs, &launch).await,
        #[cfg(feature = "durable")]
        CampaignRole::SubjectCaller => quarantine::run_caller(&addr, &certs).await,
        #[cfg(feature = "durable")]
        CampaignRole::SubjectHost(launch) => quarantine::run_host(&addr, &certs, &launch).await,
    }
}

fn emit(line: &CampaignLine) {
    emit_line(LINE_PREFIX, line);
}

async fn next_command<Command: serde::de::DeserializeOwned>(
    lines: &mut mpsc::Receiver<String>,
) -> Option<Command> {
    let raw = lines.recv().await?;
    Some(serde_json::from_str(&raw).expect("valid campaign control command JSON"))
}

fn emit_peer_ready(runtime: &RuntimeSessionId, aid: &str) {
    let runtime_id = runtime.as_str().to_owned();
    emit(&CampaignLine::PeerReady(CampaignPeerReady {
        pid: std::process::id(),
        node_aid: aid.to_owned(),
        zids: vec![runtime_id.clone()],
        runtime_id,
    }));
}

async fn open_router(policy: &RouterPolicy, addr: &str, certs: &Path) -> TransportSession {
    let network = Network::router(endpoints_for(certs, "router", addr), None, roots_for(certs));
    let access_control = render_access_control(policy).to_string();
    let mut attempt = 0_u8;
    loop {
        let mut config = network
            .to_configuration()
            .expect("campaign router network renders");
        config
            .insert_json5("access_control", &access_control)
            .expect("campaign router access_control is valid json5");
        match TransportSession::open_config(config).await {
            Ok(session) => return session,
            Err(error) => {
                attempt = attempt
                    .checked_add(1)
                    .expect("router bind attempts stay below u8::MAX");
                assert!(
                    attempt < ROUTER_BIND_ATTEMPTS,
                    "campaign router failed to bind {addr}: {error}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

async fn connected_zids(session: &TransportSession) -> BTreeSet<String> {
    session
        .native()
        .info()
        .transports()
        .await
        .map(|transport| transport.zid().to_string())
        .collect()
}

async fn await_router_ready(session: &TransportSession, request: &RouterAwait) -> RouterReady {
    let expected: BTreeSet<String> = request.zids.iter().cloned().collect();
    let mut queriers = Vec::with_capacity(request.routes.len());
    for route in &request.routes {
        queriers.push(
            session
                .native()
                .declare_querier(route.clone())
                .await
                .expect("router declares a readiness querier"),
        );
    }
    let deadline = phase_deadline();
    loop {
        let connected = connected_zids(session).await;
        let mut routes_matched = true;
        for querier in &queriers {
            let status = querier
                .matching_status()
                .await
                .expect("router reads querier matching status");
            routes_matched &= status.matching();
        }
        if routes_matched && expected.is_subset(&connected) {
            return RouterReady {
                router_pid: std::process::id(),
                connected_zids: connected.into_iter().collect(),
            };
        }
        assert!(
            Instant::now() < deadline,
            "router not ready within {CHILD_PHASE_BOUND:?}: expected {expected:?}, connected {connected:?}, routes matched {routes_matched}"
        );
        sleep(POLL).await;
    }
}

async fn run_router(policy: &RouterPolicy, addr: &str, certs: &Path) {
    let session = open_router(policy, addr, certs).await;
    emit(&CampaignLine::RouterListening {
        router_pid: std::process::id(),
    });
    let mut lines = spawn_stdin_lines();
    while let Some(LiveRouterCommand::AwaitPeers(request)) = next_command(&mut lines).await {
        let ready = await_router_ready(&session, &request).await;
        emit(&CampaignLine::RouterReady(ready));
    }
}

// ---------------------------------------------------------------------------
// Caller
// ---------------------------------------------------------------------------

type CampaignCallerApp = RunningApp<(), (), ConfiguredIdentity<ParityCallerIdentity>>;

struct CallerRefs {
    counter: RemoteRef<CampaignCounter, ParityCallerIdentity>,
    absent: RemoteRef<SiblingParityCounter, ParityCallerIdentity>,
    mode: Arc<AtomicU8>,
}

impl CallerRefs {
    fn new(app: &CampaignCallerApp, mode: Arc<AtomicU8>) -> Self {
        let host = parse_aid(HOST_AID);
        Self {
            counter: app.remote::<CampaignCounter>(host.clone()),
            absent: app.remote::<SiblingParityCounter>(host),
            mode,
        }
    }

    async fn settle(&self, live: LiveCall) -> CallerOutcome {
        let CampaignMethod::Increment(delta) = live.method else {
            panic!("live campaign caller issues only Increment calls, got {live:?}");
        };
        let counter = self
            .counter
            .clone()
            .with_schema_version(live.schema_version);
        match live.origin {
            AttemptOrigin::Authorized => {
                let timeout = match live.budget {
                    CallBudget::Campaign => CAMPAIGN_CALL_TIMEOUT,
                    CallBudget::Recovery => RECOVERY_CALL_TIMEOUT,
                };
                classify_remote_call(
                    counter
                        .with_timeout(timeout)
                        .increment(live.call, delta)
                        .await,
                )
            }
            AttemptOrigin::ForgedIdentity => {
                let counter = counter.with_timeout(FORGED_CALL_TIMEOUT);
                self.mode.store(ProofMode::Forged as u8, Ordering::Release);
                let outcome = classify_remote_call(counter.increment(live.call, delta).await);
                self.mode
                    .store(ProofMode::Authentic as u8, Ordering::Release);
                outcome
            }
            AttemptOrigin::AbsentActor => self.settle_absent(delta).await,
        }
    }

    async fn settle_batch(&self, calls: Vec<LiveCall>) -> Vec<CallerSettlement> {
        let mut tasks = tokio::task::JoinSet::new();
        for (index, live) in calls.into_iter().enumerate() {
            let counter = self
                .counter
                .clone()
                .with_schema_version(live.schema_version)
                .with_timeout(match live.budget {
                    CallBudget::Campaign => CAMPAIGN_CALL_TIMEOUT,
                    CallBudget::Recovery => RECOVERY_CALL_TIMEOUT,
                });
            assert_eq!(
                live.origin,
                AttemptOrigin::Authorized,
                "CallBatch issues only Authorized calls, got {live:?}"
            );
            let CampaignMethod::Increment(delta) = live.method else {
                panic!("CallBatch issues only Increment calls, got {live:?}");
            };
            tasks.spawn(async move {
                let outcome = classify_remote_call(counter.increment(live.call, delta).await);
                (
                    index,
                    CallerSettlement {
                        call: live.call,
                        outcome,
                    },
                )
            });
        }
        let mut indexed = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            indexed.push(joined.expect("batch caller task joins"));
        }
        indexed.sort_by_key(|(index, _)| *index);
        indexed
            .into_iter()
            .map(|(_, settlement)| settlement)
            .collect()
    }

    /// An absent protocol refuses before sending only once a host advertisement is cached;
    /// `Unreachable` (no route yet) is retried because nothing was sent.
    async fn settle_absent(&self, delta: u64) -> CallerOutcome {
        let absent = self.absent.clone().with_timeout(CAMPAIGN_CALL_TIMEOUT);
        let deadline = phase_deadline();
        loop {
            let outcome = classify_remote_call(absent.increment(delta).await);
            let unrouted = outcome == CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable);
            if !unrouted || !another_call_fits(deadline, CAMPAIGN_CALL_TIMEOUT) {
                return outcome;
            }
            sleep(POLL).await;
        }
    }

    /// Read until the host answers at `schema_version`; reads never mutate, so they are not
    /// campaign attempts. `Unreachable` and `Uncertain` retry within the phase bound,
    /// `Incompatible` only while an in-flight `republish_discovery` push can still arrive.
    async fn warm_route(&self, schema_version: NonZeroU64) -> Result<(), CallerOutcome> {
        let counter = self
            .counter
            .clone()
            .with_schema_version(schema_version)
            .with_timeout(CAMPAIGN_CALL_TIMEOUT);
        let deadline = phase_deadline();
        let push_window = Instant::now();
        loop {
            match classify_remote_call(counter.value().await) {
                CallerOutcome::Completed(_) => return Ok(()),
                CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible)
                    if push_window.elapsed() < PUSH_CONVERGENCE_BOUND =>
                {
                    sleep(POLL).await;
                }
                CallerOutcome::RefusedPreSend(PreSendRefusal::Unreachable)
                | CallerOutcome::Uncertain
                    if another_call_fits(deadline, CAMPAIGN_CALL_TIMEOUT) =>
                {
                    sleep(POLL).await;
                }
                cold => return Err(cold),
            }
        }
    }
}

async fn run_caller(addr: &str, certs: &Path) {
    let mode = Arc::new(AtomicU8::new(ProofMode::Authentic as u8));
    let network = Network::client(endpoints_for(certs, "caller", addr), roots_for(certs));
    let identity = ParityCallerIdentity::new(parse_aid(CALLER_AID), network, Arc::clone(&mode))
        .with_max_route_ttl(CAMPAIGN_ROUTE_TTL_MILLIS);
    let app = App::new()
        .test_identity(identity)
        .start()
        .await
        .expect("campaign caller starts");
    emit_peer_ready(app.remote_runtime_id(), CALLER_AID);
    let refs = CallerRefs::new(&app, mode);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveCallerCommand>(&mut lines).await {
        match command {
            LiveCallerCommand::Call(live) => {
                let outcome = refs.settle(live).await;
                emit(&CampaignLine::Settled(CallerSettlement {
                    call: live.call,
                    outcome,
                }));
            }
            LiveCallerCommand::CallBatch(calls) => {
                let settlements = refs.settle_batch(calls).await;
                emit(&CampaignLine::BatchSettled(settlements));
            }
            LiveCallerCommand::WarmRoute { schema_version } => {
                let line = refs
                    .warm_route(schema_version)
                    .await
                    .map_or_else(CampaignLine::RouteCold, |()| CampaignLine::RouteWarm);
                emit(&line);
            }
            #[cfg(feature = "durable")]
            ledger @ (LiveCallerCommand::CommitDurable(_)
            | LiveCallerCommand::DrainJobs { .. }
            | LiveCallerCommand::ReadSettled { .. }
            | LiveCallerCommand::CallDirect { .. }) => {
                panic!("the counter caller has no ledger for {ledger:?}")
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Host
// ---------------------------------------------------------------------------

fn drain_observed(observed: &Arc<Mutex<Vec<CampaignLine>>>) {
    let lines = {
        let mut guard = observed.lock().unwrap_or_else(PoisonError::into_inner);
        core::mem::take(&mut *guard)
    };
    for line in &lines {
        emit(line);
    }
}

type CampaignHostApp = RunningApp<
    (crate::remote::Exposed<HostedCampaignCounter>, ()),
    (),
    ConfiguredIdentity<RecordingHostIdentity<ParityHostIdentity>>,
>;

struct HostState {
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    caller_grant: Arc<AtomicU8>,
    schema_version: Arc<core::sync::atomic::AtomicU64>,
    gate_ext: ExternalActor<CampaignGateProtocol>,
    gate_recipient: EstablishedRecipient<CampaignGateProtocol>,
    ctx: Arc<HostDispatchContext>,
    applied_router: tokio::task::JoinHandle<()>,
    replies_router: tokio::task::JoinHandle<()>,
    applied_before_hold: u64,
}

async fn release_host_gate(state: &mut HostState, app: &CampaignHostApp) {
    // The first held increment applies before it blocks on the gate; every later apply is one the
    // gate held back. A hold that never applies is reported, so that `judge` rejects the run.
    let first_held = state
        .applied_before_hold
        .checked_add(1)
        .expect("the apply count stays below u64::MAX");
    let held = timeout(HOLD_APPLY_BOUND, state.ctx.wait_applied(first_held)).await;
    let applied_while_held = *state.ctx.applied_rx.borrow();
    state.ctx.set_gate_mode(GateMode::Open);
    let counter = app.actor::<HostedCampaignCounter, _>();
    let local_id = state.ctx.allocate_local_call_id();
    let rx = state.ctx.register_reply(local_id);
    let value_fut = async {
        calls::local(&counter)
            .send(CounterMessage::Value {
                local_id,
                unread: None,
            })
            .await
            .expect("send local value barrier");
        rx.await.expect("receive local value barrier")
    };
    tokio::pin!(value_fut);
    let barrier_reply = loop {
        tokio::select! {
            done = &mut value_fut => break done,
            token = state.gate_ext.receive() => {
                if token.is_none() {
                    break value_fut.await;
                }
            }
        }
    };
    state.ctx.wait_applied(barrier_reply.applied_count).await;
    emit(&match held {
        Ok(()) => CampaignLine::GateReleased {
            held_applies: barrier_reply
                .applied_count
                .checked_sub(applied_while_held)
                .expect("the apply count never goes back"),
        },
        Err(_elapsed) => CampaignLine::GateStalled,
    });
}

async fn shutdown_host_app(mut state: HostState, app: CampaignHostApp) {
    let mut shutdown_task = tokio::spawn(app.shutdown_with_report());
    let report = loop {
        tokio::select! {
            finished = &mut shutdown_task => {
                break finished
                    .expect("campaign host shutdown joins")
                    .expect("campaign host shuts down cleanly");
            }
            token = state.gate_ext.receive() => {
                if token.is_none() {
                    break shutdown_task
                        .await
                        .expect("campaign host shutdown joins")
                        .expect("campaign host shuts down cleanly");
                }
            }
        }
    };
    let retired_cleanly = |actor: &RetiredActor| {
        actor.retirement().retirement() == RetirementAssessment::Established
            && actor.retirement().failures() == ActorFailureAssessment::NoFailuresFound
    };
    let retirement = if report.actors().iter().all(retired_cleanly) {
        HostRetirement::Clean
    } else {
        HostRetirement::Unproven
    };
    let unread_count = report
        .actors()
        .iter()
        .map(RetiredActor::unread_count)
        .max()
        .unwrap_or(0);
    // `Exposure::withdraw` joins every in-flight `answer` task, and each `answer` awaits
    // `reply_rx`, which `replies_router` resolves only after `ctx.wait_applied`. Every
    // applied outcome is therefore already in `state.observed` when `shutdown_task` ends.
    state.applied_router.abort();
    state.replies_router.abort();
    drain_observed(&state.observed);
    emit(&CampaignLine::ShutdownComplete(HostShutdown {
        unread_count,
        retirement,
    }));
}

fn spawn_applied_router(
    mut applied_ext: ExternalActor<AppliedOutcomeProtocol>,
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    applied_tx: watch::Sender<u64>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(envelope) = applied_ext.receive().await {
            let outcome = envelope.message;
            {
                let mut guard = observed.lock().unwrap_or_else(PoisonError::into_inner);
                guard.push(CampaignLine::Applied(outcome.apply));
            }
            let _sent = applied_tx.send(outcome.applied_count);
        }
    })
}

fn spawn_replies_router(
    mut replies_ext: ExternalActor<ReplyOutcomeProtocol>,
    ctx: Arc<HostDispatchContext>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(envelope) = replies_ext.receive().await {
            let reply = envelope.message;
            ctx.wait_applied(reply.applied_count).await;
            ctx.deliver_reply(reply);
        }
    })
}

async fn start_host(addr: &str, certs: &Path, launch: HostLaunch) -> (HostState, CampaignHostApp) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let caller_grant = Arc::new(AtomicU8::new(CallerGrant::Authorized as u8));
    let schema_version = Arc::new(core::sync::atomic::AtomicU64::new(
        launch.initial_schema_version.get(),
    ));
    let generation =
        NonZeroU64::new(u64::from(launch.generation)).expect("campaign host generation is nonzero");

    let builder = App::new()
        .mailbox_capacity(MailboxCapacity::new(1).expect("positive mailbox capacity"))
        .test_identity(RecordingHostIdentity::<ParityHostIdentity> {
            inner: host_identity(addr, certs, HostPolicy::AllowAll),
            observed: Arc::clone(&observed),
            generation,
            caller_grant: Arc::clone(&caller_grant),
            schema_version: Arc::clone(&schema_version),
        });

    let applied_ext = builder
        .external::<AppliedOutcomeProtocol>()
        .expect("applied outcome external actor");
    let applied_recipient = applied_ext.recipient();
    let (applied_tx, applied_rx) = watch::channel(0_u64);
    let applied_router = spawn_applied_router(applied_ext, Arc::clone(&observed), applied_tx);

    let gate_ext = builder
        .external::<CampaignGateProtocol>()
        .expect("gate external actor");
    let gate_recipient = gate_ext.recipient();
    let ingress_ext = builder
        .external::<CampaignGateProtocol>()
        .expect("ingress external actor");
    let replies_ext = builder
        .external::<ReplyOutcomeProtocol>()
        .expect("reply outcome external actor");
    let replies_recipient = replies_ext.recipient();

    let ctx = Arc::new(HostDispatchContext {
        observed: Arc::clone(&observed),
        ingress: Mutex::new(GatedIngress {
            gate_mode: GateMode::Open,
            actor: ingress_ext,
        }),
        next_local_id: core::sync::atomic::AtomicU64::new(1),
        replies: Mutex::new(BTreeMap::new()),
        applied_rx,
    });
    HOST_CONTEXT
        .set(Arc::clone(&ctx))
        .ok()
        .expect("host dispatch context initialized once per process");
    let replies_router = spawn_replies_router(replies_ext, Arc::clone(&ctx));

    let app = builder
        .actor(
            HostedCampaignCounter(GatedCampaignCounter {
                value: 0,
                applied_count: 0,
                applied: applied_recipient,
                gate: gate_recipient.clone(),
                replies: replies_recipient,
            })
            .expose(),
        )
        .start()
        .await
        .expect("campaign host starts");
    let state = HostState {
        observed,
        caller_grant,
        schema_version,
        gate_ext,
        gate_recipient,
        ctx,
        applied_router,
        replies_router,
        applied_before_hold: 0,
    };
    (state, app)
}

async fn run_host(addr: &str, certs: &Path, launch: HostLaunch) {
    let (mut state, app) = start_host(addr, certs, launch).await;
    emit_peer_ready(app.remote_runtime_id(), HOST_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveHostCommand>(&mut lines).await {
        match command {
            LiveHostCommand::Revoke => {
                state
                    .caller_grant
                    .store(CallerGrant::Revoked as u8, Ordering::Release);
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::RestoreGrant => {
                state
                    .caller_grant
                    .store(CallerGrant::Authorized as u8, Ordering::Release);
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::SaturateMailbox(mode) => {
                let next_mode = match mode {
                    SaturateMode::StayRunning => GateMode::HoldStayRunning,
                    SaturateMode::StopAfterFirst => GateMode::HoldStopAfterFirst,
                };
                while state
                    .gate_ext
                    .try_send(&state.gate_recipient, CampaignGateToken)
                    .is_ok()
                {}
                state.applied_before_hold = *state.ctx.applied_rx.borrow();
                state.ctx.set_gate_mode(next_mode);
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::ReleaseGate => release_host_gate(&mut state, &app).await,
            LiveHostCommand::Shutdown => {
                shutdown_host_app(state, app).await;
                return;
            }
            LiveHostCommand::SetSchemaVersion(version) => {
                state.schema_version.store(version.get(), Ordering::Release);
                app.republish_discovery()
                    .await
                    .expect("campaign host republishes discovery with new schema version");
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::Report => {
                drain_observed(&state.observed);
                emit(&CampaignLine::Synced);
            }
            #[cfg(feature = "durable")]
            LiveHostCommand::ReportLedger
            | LiveHostCommand::RepublishDiscovery
            | LiveHostCommand::DrainWakes { .. } => {
                panic!("the counter host has no ledger")
            }
        }
    }
    state.applied_router.abort();
    state.replies_router.abort();
}

#[test]
fn rendered_access_control_passes_the_zenoh_config_schema() {
    let restricted = RestrictedAcl::new(vec![
        AclBlock {
            subject_zids: vec![String::from("a1b2c3d4e5f60718")],
            target_node_aid: String::from(HOST_AID),
            direction: AclDirection::DenyIngress,
        },
        AclBlock {
            subject_zids: vec![String::from("1827364554637281")],
            target_node_aid: String::from(CALLER_AID),
            direction: AclDirection::DenyEgress,
        },
    ])
    .expect("valid campaign ACL");
    for policy in [RouterPolicy::Open, RouterPolicy::Restricted(restricted)] {
        let mut config = Config::default();
        let inserted = config
            .insert_json5(
                "access_control",
                &render_access_control(&policy).to_string(),
            )
            .map_err(|error| error.to_string());
        assert_eq!(inserted, Ok(()), "{policy:?}");
    }
    let mut config = Config::default();
    let misspelled = config.insert_json5(
        "access_control",
        r#"{ "enabled": true, "default_permision": "allow" }"#,
    );
    assert!(
        misspelled.is_err(),
        "the schema rejects a misspelled access_control field"
    );
}

#[test]
fn only_an_invalid_verdict_is_recorded_as_a_forged_refusal() {
    let verdicts: [VerificationFailure; 5] = [
        VerificationFailure::Invalid(InvalidEvidence::Proof(None)),
        VerificationFailure::Invalid(InvalidEvidence::Binding),
        VerificationFailure::Invalid(InvalidEvidence::Assurance),
        VerificationFailure::Stale(None),
        VerificationFailure::Unavailable(None),
    ];
    assert_eq!(
        verdicts.each_ref().map(verification_refusal),
        [
            HostRefusal::Unverified,
            HostRefusal::Unverified,
            HostRefusal::Unverified,
            HostRefusal::VerificationInconclusive,
            HostRefusal::VerificationInconclusive,
        ]
    );
}
