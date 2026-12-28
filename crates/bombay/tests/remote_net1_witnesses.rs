//! Public `App` + mTLS Zenoh NET1 acceptance witnesses (`R03`, `R11`, `R16`, `R18`, `C-04`).
//!
//! Uses only public `bombay` APIs (`App::test_identity`, `#[bombay::actor(remote)]`,
//! `RegisteredActor` + `RemoteActor`, `.expose()`, `app.remote::<A>(peer)`, `StopHandle`,
//! `MailboxCapacity`, `ShutdownReport`) and the shared `network_support` TLS fixtures.
#![cfg(feature = "remote")]

mod network_support;

use core::fmt;
use core::future::{Future, ready};
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock, PoisonError, mpsc as std_mpsc};

use behavior_actors::StopOnShutdown;
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol, Never, User,
};
use bombay::ports::identity::{
    AuthorityTime, AuthorizationDenial, DelegationChain, DelegationGrant, DelegationLimits,
    DeploymentId, EvidenceClaims, GrantId, GrantParent, IdentityAssurance, InvalidEvidence,
    NodeAid, OperationPermission, PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput,
    RequestBinding, TenantId, VerificationContext, VerificationEpoch, VerificationFailure,
    VerificationInput,
};
use bombay::prelude::*;
use bombay::remote::{
    CallOutput, DispatchError, InboundCall, MeshIdentity, Network, RemoteActor, RemoteCallError,
    RemoteCaller, RemoteProtocol, RemoteRefusal, RemoteUncertainty, request_binding,
};
use bombay::testing::{SimulatedMeshIdentity, SimulatedProofError};
use bombay::{
    ActorFailureAssessment, ActorRef, LaunchPhase, LocalCallError, LocalClient, MailAddr,
    MailboxCapacity, RegisteredActor, RetirementAssessment, RunningApp, StartupError, StopHandle,
    TrySendError,
};
use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_listener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

const HOST_A: &str = "EGhvc3QtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const HOST_B: &str = "EGhvc3QtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ADMIN_CALLER: &str = "DGFkbWluAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SPOOF_GRANT: &str = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SPOOF_ROOT: &str = "EHJvb3QtYXV0aG9yaXR5AAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x5eed;
const BOUND: Duration = Duration::from_secs(30);
const SHORT_TIMEOUT: Duration = Duration::from_millis(600);
const READY_POLL: Duration = Duration::from_millis(15);

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().expect("valid test node AID")
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-net1")).expect("valid test deployment")
}

fn reserve_address() -> String {
    let listener = reserve_listener();
    let port = listener
        .local_addr()
        .expect("reserved listener port")
        .port();
    drop(listener);
    format!("localhost:{port}")
}

async fn start_router_with_retry(
    address: &str,
) -> RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>> {
    let mut attempt = 0_u8;
    loop {
        let network = Network::router(
            endpoints(&Holder::Router, vec![address.to_owned()]),
            None,
            deployment_roots(),
        );
        match App::new()
            .test_identity(SimulatedMeshIdentity::new(
                aid(ROUTER),
                deployment(),
                network,
                SECRET,
            ))
            .start()
            .await
        {
            Ok(app) => return app,
            Err(error) => {
                attempt = attempt.saturating_add(1);
                assert!(
                    attempt < 25,
                    "router failed to bind {address} after retries: {error}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared public actors
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct Counter {
    value: u64,
}

#[bombay::actor(remote)]
impl Counter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value = self.value.saturating_add(by);
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

#[derive(Clone, Debug, Default)]
struct TwinCounter {
    value: u64,
}

#[bombay::actor(remote = "Counter")]
impl TwinCounter {
    const fn value(&self) -> u64 {
        self.value
    }
}

async fn await_counter_ready(
    counter: &bombay::remote::RemoteRef<Counter, SimulatedMeshIdentity>,
    expected: u64,
) {
    timeout(BOUND, async {
        loop {
            match counter.value().await {
                Ok(value) => {
                    assert_eq!(value, expected);
                    return;
                }
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("counter route becomes ready within bound");
}

// ---------------------------------------------------------------------------
// R03: Distinct local numeric MailAddr isolation across live hosts +
//      volatile host restart retaining stable ScopedActorId while fencing
//      stale-cached RemoteRef and resetting state to 0.
// ---------------------------------------------------------------------------

async fn start_counter_client_host(
    node: &str,
    router_addr: &str,
) -> RunningApp<
    (bombay::remote::Exposed<Counter>, ()),
    (),
    bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
> {
    App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aid(node),
            deployment(),
            Network::client(
                endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
                deployment_roots(),
            ),
            SECRET,
        ))
        .actor(Counter::default().expose())
        .start()
        .await
        .expect("counter host starts")
}

async fn start_caller_client(
    node: &str,
    router_addr: &str,
) -> RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>> {
    App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aid(node),
            deployment(),
            Network::client(
                endpoints(&Holder::Caller, vec![router_addr.to_owned()]),
                deployment_roots(),
            ),
            SECRET,
        ))
        .start()
        .await
        .expect("caller starts")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r03_public_host_isolation_and_volatile_restart() {
    timeout(BOUND, async {
        let router_addr = reserve_address();
        let router = start_router_with_retry(&router_addr).await;

        let host_a = start_counter_client_host(HOST_A, &router_addr).await;
        let host_b = start_counter_client_host(HOST_B, &router_addr).await;
        let caller = start_caller_client(CALLER, &router_addr).await;

        let ref_a = caller.remote::<Counter>(aid(HOST_A));
        let stale_b = caller
            .remote::<Counter>(aid(HOST_B))
            .with_timeout(SHORT_TIMEOUT);
        await_counter_ready(&ref_a, 0).await;
        await_counter_ready(&stale_b, 0).await;

        assert_eq!(ref_a.increment(10).await.expect("host A increment"), 10);
        assert_eq!(stale_b.increment(3).await.expect("host B increment"), 3);
        assert_eq!(ref_a.value().await.expect("host A value"), 10);
        assert_eq!(stale_b.value().await.expect("host B value"), 3);

        let report_a = host_a
            .shutdown_with_report()
            .await
            .expect("host A shuts down");
        let report_b = host_b
            .shutdown_with_report()
            .await
            .expect("host B shuts down");
        assert_eq!(
            report_a.actors()[0].address(),
            report_b.actors()[0].address(),
            "two independent hosts allocate identical local numeric MailAddr without cross-delivery"
        );

        let host_b_gen2 = start_counter_client_host(HOST_B, &router_addr).await;
        let fresh_b = caller.remote::<Counter>(aid(HOST_B));
        await_counter_ready(&fresh_b, 0).await;

        // Under #475 shared Mesh RouteCache (Joel Decision 3a), once host_b withdraws and
        // fresh_b learns host_b_gen2, held stale_b routes cleanly to gen-2 with zero reconnect
        // ceremony (starting from gen-2's fresh 0 state, never gen-1's 3).
        assert_eq!(
            stale_b
                .increment(99)
                .await
                .expect("held RemoteRef routes to gen-2"),
            99
        );
        assert_eq!(fresh_b.value().await.expect("gen-2 counter sees 99"), 99);
        assert_eq!(
            fresh_b.increment(1).await.expect("fresh gen-2 increment"),
            100
        );

        caller.shutdown().await.expect("caller retires");
        host_b_gen2.shutdown().await.expect("host B gen-2 retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("R03 finishes in bound");
}

// ---------------------------------------------------------------------------
// R11: Public #[bombay::actor(remote)] with #[bombay(permission = "stop")]
//      triggering StopHandle alongside SiblingCounter and principal-aware
//      MeshIdentity.
// ---------------------------------------------------------------------------

struct ManagedCounter {
    value: u64,
    stop_slot: Arc<OnceLock<StopHandle>>,
}

#[bombay::actor(remote)]
impl ManagedCounter {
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

#[derive(Clone, Debug, Default)]
struct SiblingCounter {
    value: u64,
}

#[bombay::actor(remote)]
impl SiblingCounter {
    fn increment(&mut self, by: u64) -> u64 {
        self.value = self.value.saturating_add(by);
        self.value
    }

    const fn value(&self) -> u64 {
        self.value
    }
}

struct PrincipalStopIdentity {
    inner: SimulatedMeshIdentity,
    stop_principals: BTreeSet<PrincipalAid>,
}

impl MeshIdentity for PrincipalStopIdentity {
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
        if request.scope.operation.permission == OperationPermission::Stop
            && !self.stop_principals.contains(&request.caller.principal)
        {
            return Err(AuthorizationDenial::Forbidden);
        }
        Ok(())
    }
}

async fn await_sibling_ready(
    sibling: &bombay::remote::RemoteRef<SiblingCounter, SimulatedMeshIdentity>,
) {
    timeout(BOUND, async {
        loop {
            match sibling.value().await {
                Ok(value) => {
                    assert_eq!(value, 0);
                    return;
                }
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
    .expect("sibling route ready");
}

async fn await_managed_ready(
    managed: &bombay::remote::RemoteRef<ManagedCounter, SimulatedMeshIdentity>,
) {
    timeout(BOUND, async {
        loop {
            match managed.value().await {
                Ok(value) => {
                    assert_eq!(value, 0);
                    return;
                }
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
    .expect("managed route ready");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r11_public_macro_stop_permission_gate_and_sibling_isolation() {
    timeout(BOUND, async {
        let router_addr = reserve_address();
        let router = start_router_with_retry(&router_addr).await;

        let stop_slot = Arc::new(OnceLock::new());
        let admin_principal: PrincipalAid = ADMIN_CALLER.parse().expect("valid admin AID");
        let host = App::new()
            .test_identity(PrincipalStopIdentity {
                inner: SimulatedMeshIdentity::new(
                    aid(HOST_A),
                    deployment(),
                    Network::client(
                        endpoints(&Holder::Recipient, vec![router_addr.clone()]),
                        deployment_roots(),
                    ),
                    SECRET,
                ),
                stop_principals: BTreeSet::from([admin_principal]),
            })
            .actor(
                ManagedCounter {
                    value: 0,
                    stop_slot: Arc::clone(&stop_slot),
                }
                .expose(),
            )
            .actor(SiblingCounter::default().expose())
            .start()
            .await
            .expect("host starts");
        stop_slot
            .set(host.stop_handle())
            .expect("stop handle set once");

        let denied_caller = start_caller_client(CALLER, &router_addr).await;
        let admin_caller = start_caller_client(ADMIN_CALLER, &router_addr).await;

        let denied_managed = denied_caller.remote::<ManagedCounter>(aid(HOST_A));
        let admin_managed = admin_caller.remote::<ManagedCounter>(aid(HOST_A));
        let sibling_ref = denied_caller.remote::<SiblingCounter>(aid(HOST_A));
        let admin_sibling_ref = admin_caller.remote::<SiblingCounter>(aid(HOST_A));
        await_sibling_ready(&sibling_ref).await;
        await_managed_ready(&denied_managed).await;
        await_managed_ready(&admin_managed).await;
        await_sibling_ready(&admin_sibling_ref).await;

        let incremented = denied_managed.increment(4).await.expect("Send allowed");
        assert_eq!(incremented, 4);

        let denied = denied_managed.trigger_stop().await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
            ),
            "unauthorized Stop must be Denied(Forbidden): {denied:?}"
        );
        let denied_stop_wait = timeout(Duration::from_millis(150), host.stopped()).await;
        assert!(
            denied_stop_wait.is_err(),
            "denied Stop must not trigger StopHandle"
        );

        let stopped_at = admin_managed
            .trigger_stop()
            .await
            .expect("authorized Stop succeeds");
        assert_eq!(stopped_at, 4);
        timeout(Duration::from_secs(2), host.stopped())
            .await
            .expect("StopHandle resolved host.stopped()");

        let sibling_first = sibling_ref.increment(7).await.expect("sibling live");
        assert_eq!(sibling_first, 7);
        let sibling_second = sibling_ref.increment(2).await.expect("sibling live");
        assert_eq!(sibling_second, 9);

        denied_caller
            .shutdown()
            .await
            .expect("denied caller retires");
        admin_caller.shutdown().await.expect("admin caller retires");
        let report = host
            .shutdown_with_report()
            .await
            .expect("host shuts down cleanly");
        assert_eq!(
            report.assessment().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            report.assessment().failures(),
            ActorFailureAssessment::NoFailuresFound
        );
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("R11 finishes in bound");
}

// ---------------------------------------------------------------------------
// R18: Router reconnect preserves single actor initialization (init_count == 1)
//      on a raw RegisteredActor + RemoteActor behavior behind ClientA -> Router -> ClientB.
// ---------------------------------------------------------------------------

enum TrackedCall {
    Increment {
        by: u64,
        reply: oneshot::Sender<u64>,
    },
    Value {
        reply: oneshot::Sender<u64>,
    },
}

struct InitTrackedBehavior {
    value: u64,
    init_count: Arc<AtomicUsize>,
}

#[bombay::actor]
impl InitTrackedBehavior {
    fn init(&mut self) -> BehaviorActed<Self> {
        self.init_count.fetch_add(1, Ordering::Release);
        Ok(Actions::cont())
    }

    fn receive(&mut self, call: TrackedCall) -> BehaviorActed<Self> {
        match call {
            TrackedCall::Increment { by, reply } => {
                self.value = self.value.saturating_add(by);
                let _sent = reply.send(self.value);
                Ok(Actions::cont())
            }
            TrackedCall::Value { reply } => {
                let _sent = reply.send(self.value);
                Ok(Actions::cont())
            }
        }
    }
}

struct HostedInitTracked(InitTrackedBehavior);

impl RegisteredActor for HostedInitTracked {
    type Behavior = StopOnShutdown<InitTrackedBehavior>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.stop_on_shutdown()
    }
}

struct InitTrackedClient<Id: MeshIdentity> {
    caller: RemoteCaller<Id>,
}

impl<Id: MeshIdentity> Clone for InitTrackedClient<Id> {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
        }
    }
}

impl<Id: MeshIdentity> From<RemoteCaller<Id>> for InitTrackedClient<Id> {
    fn from(caller: RemoteCaller<Id>) -> Self {
        Self { caller }
    }
}

impl<Id: MeshIdentity> AsRef<RemoteCaller<Id>> for InitTrackedClient<Id> {
    fn as_ref(&self) -> &RemoteCaller<Id> {
        &self.caller
    }
}

impl<Id: MeshIdentity> fmt::Debug for InitTrackedClient<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("InitTrackedClient")
            .field("caller", &self.caller)
            .finish()
    }
}

impl<Id: MeshIdentity> InitTrackedClient<Id> {
    async fn increment(&self, by: u64) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("increment", (by,)).await
    }

    async fn value(&self) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("value", ()).await
    }
}

impl RemoteProtocol for HostedInitTracked {
    const PROTOCOL: &'static str = "InitTracked";
    type RemoteClient<Id: MeshIdentity> = InitTrackedClient<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        match method {
            "increment" | "value" => Some(OperationPermission::Send),
            _ => None,
        }
    }
}

impl RemoteActor for HostedInitTracked {
    async fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        match call.method() {
            "increment" => {
                let (by,): (u64,) = call.arguments().map_err(DispatchError::Arguments)?;
                let (reply_tx, reply_rx) = oneshot::channel();
                calls::local(actor)
                    .send(TrackedCall::Increment {
                        by,
                        reply: reply_tx,
                    })
                    .await?;
                let out = reply_rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&out).map_err(DispatchError::Output)
            }
            "value" => {
                let (reply_tx, reply_rx) = oneshot::channel();
                calls::local(actor)
                    .send(TrackedCall::Value { reply: reply_tx })
                    .await?;
                let out = reply_rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&out).map_err(DispatchError::Output)
            }
            other => Err(DispatchError::UnknownMethod(other.into())),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r18_router_reconnect_preserves_single_actor_initialization() {
    timeout(BOUND, async {
        let router_addr = reserve_address();
        let router_one = start_router_with_retry(&router_addr).await;

        let init_count = Arc::new(AtomicUsize::new(0));
        let host = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                aid(HOST_B),
                deployment(),
                Network::client(
                    endpoints(&Holder::Recipient, vec![router_addr.clone()]),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .actor(
                HostedInitTracked(InitTrackedBehavior {
                    value: 0,
                    init_count: Arc::clone(&init_count),
                })
                .expose(),
            )
            .start()
            .await
            .expect("host starts");
        let caller = App::new()
            .test_identity(SimulatedMeshIdentity::new(
                aid(CALLER),
                deployment(),
                Network::client(
                    endpoints(&Holder::Caller, vec![router_addr.clone()]),
                    deployment_roots(),
                ),
                SECRET,
            ))
            .start()
            .await
            .expect("caller starts");

        let tracked = caller.remote::<HostedInitTracked>(aid(HOST_B));
        timeout(BOUND, async {
            loop {
                match tracked.value().await {
                    Ok(value) => {
                        assert_eq!(value, 0);
                        return;
                    }
                    Err(
                        RemoteCallError::Refused(RemoteRefusal::Unreachable)
                        | RemoteCallError::Uncertain(
                            RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                        ),
                    ) => sleep(READY_POLL).await,
                    Err(other) => panic!("unexpected tracked readiness error: {other:?}"),
                }
            }
        })
        .await
        .expect("tracked route ready before router restart");

        assert_eq!(tracked.increment(1).await.expect("pre-restart call"), 1);
        assert_eq!(init_count.load(Ordering::Acquire), 1);

        // Shut down Router #1 and start Router #2 on the exact same address while host & caller stay live.
        router_one.shutdown().await.expect("router one retires");
        let router_two = start_router_with_retry(&router_addr).await;

        timeout(BOUND, async {
            loop {
                match tracked.value().await {
                    Ok(value) => {
                        assert_eq!(value, 1);
                        return;
                    }
                    Err(
                        RemoteCallError::Refused(RemoteRefusal::Unreachable)
                        | RemoteCallError::Uncertain(
                            RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                        ),
                    ) => sleep(READY_POLL).await,
                    Err(other) => panic!("unexpected post-restart readiness error: {other:?}"),
                }
            }
        })
        .await
        .expect("tracked route recovers after router restart");

        assert_eq!(tracked.increment(2).await.expect("post-restart call 1"), 3);
        assert_eq!(tracked.increment(3).await.expect("post-restart call 2"), 6);
        assert_eq!(
            init_count.load(Ordering::Acquire),
            1,
            "intermediate router reconnect must never repeat actor initialization"
        );

        caller.shutdown().await.expect("caller retires");
        host.shutdown().await.expect("host retires");
        router_two.shutdown().await.expect("router two retires");
    })
    .await
    .expect("R18 reconnect finishes in bound");
}

// ---------------------------------------------------------------------------
// R16: Failed App::start produces zero premature exposures (Uncertain(NoReply)
//      while init held; Refused(Unreachable) after StartupError rollback),
//      duplicate protocol fails pre-start, and deterministic rogue spoofer
//      using ForgingSpooferIdentity yields Uncertain(Unverified(_)).
// ---------------------------------------------------------------------------

#[derive(Debug, thiserror::Error)]
#[error("gated initialization refused")]
struct GatedInitFailure;

struct GatedFailingInitActor {
    entered: Option<std_mpsc::SyncSender<()>>,
    release: Option<std_mpsc::Receiver<()>>,
}

#[bombay::actor(message = Never, error = GatedInitFailure)]
impl GatedFailingInitActor {
    fn init(&mut self) -> BehaviorActed<Self> {
        if let Some(entered) = self.entered.take() {
            let _sent = entered.send(());
        }
        if let Some(release) = self.release.take() {
            let _released = release.recv_timeout(Duration::from_secs(10));
        }
        Err(GatedInitFailure)
    }
}

/// Public-`MeshIdentity` rogue spoofer wrapper: signs discovery advertisements
/// honestly so the caller resolves it, accepts any well-formed inbound request
/// by decoding its claimed `RequestBinding`, and seals replies with a forged
/// secret (`SECRET ^ 1`) so an honest caller deterministically observes
/// `Uncertain(Unverified(_))`.
struct ForgingSpooferIdentity {
    honest_discovery: SimulatedMeshIdentity,
    forged_signer: SimulatedMeshIdentity,
}

impl ForgingSpooferIdentity {
    fn synthetic_delegation(
        binding: &RequestBinding,
    ) -> Result<DelegationChain, SimulatedProofError> {
        let controller = &binding.scope.actor.controller;
        let issuer = if *controller == binding.caller.principal {
            SPOOF_ROOT
                .parse::<PrincipalAid>()
                .map_err(SimulatedProofError::Root)?
        } else {
            controller.clone()
        };
        let grant = DelegationGrant {
            id: SPOOF_GRANT
                .parse::<GrantId>()
                .map_err(SimulatedProofError::Grant)?,
            deployment: binding.deployment.clone(),
            parent: GrantParent::Root,
            issuer,
            subject: binding.caller.principal.clone(),
            issuer_revision: binding.authority_revision,
            expires_at: AuthorityTime(u64::MAX),
            scopes: BTreeSet::from([binding.scope.clone()]),
        };
        DelegationChain::new(
            vec![grant],
            DelegationLimits {
                depth: NonZeroUsize::MIN,
                scopes_per_grant: NonZeroUsize::MIN,
            },
        )
        .map_err(SimulatedProofError::Delegation)
    }
}

impl MeshIdentity for ForgingSpooferIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.forged_signer.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.forged_signer.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.forged_signer.tenant()
    }

    fn network(&self) -> &Network {
        self.forged_signer.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        self.forged_signer.assurance()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        match input.subject {
            ProofSubject::NodeAdvertisement(_) | ProofSubject::AdvertisementWithdrawal(_) => {
                self.honest_discovery.protect(input).await
            }
            _ => self.forged_signer.protect(input).await,
        }
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>>>
    + Send
    + 'a {
        let invalid = |cause| VerificationFailure::Invalid(InvalidEvidence::Proof(Some(cause)));
        let result = match input.context {
            VerificationContext::InboundRequest { .. } => request_binding(input.protected)
                .map_err(|cause| invalid(SimulatedProofError::Envelope(cause)))
                .and_then(|binding| {
                    let chain = Self::synthetic_delegation(&binding).map_err(invalid)?;
                    Ok(Arc::new(EvidenceClaims {
                        epoch: VerificationEpoch(0),
                        expires_at: AuthorityTime(u64::MAX),
                        proof: ProofEvidence::Request {
                            binding,
                            delegation: chain,
                        },
                    }))
                }),
            VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. }
            | VerificationContext::InboundTopicPublication { .. } => {
                Err(VerificationFailure::Invalid(InvalidEvidence::Purpose))
            }
            VerificationContext::Expected(expected) => match expected {
                ProofSubject::Request(request) => Self::synthetic_delegation(request)
                    .map_err(invalid)
                    .map(|chain| {
                        Arc::new(EvidenceClaims {
                            epoch: VerificationEpoch(0),
                            expires_at: AuthorityTime(u64::MAX),
                            proof: ProofEvidence::Request {
                                binding: request.clone(),
                                delegation: chain,
                            },
                        })
                    }),
                ProofSubject::Forward(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Forward(request.clone()),
                })),
                ProofSubject::Reply(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Reply(request.clone()),
                })),
                ProofSubject::Denial(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Denial(request.clone()),
                })),
                ProofSubject::NodeAdvertisement(advertisement) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: advertisement.expires_at(),
                    proof: ProofEvidence::NodeAdvertisement(advertisement.clone()),
                })),
                ProofSubject::AdvertisementWithdrawal(withdrawal) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: withdrawal.expires_at,
                    proof: ProofEvidence::AdvertisementWithdrawal(withdrawal.clone()),
                })),
                ProofSubject::TopicPublication(binding) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: binding.expires_at,
                    proof: ProofEvidence::TopicPublication(binding.clone()),
                })),
            },
        };
        ready(result)
    }
}

async fn r16_assert_gated_init_rollback(
    router_addr: &str,
    caller: &RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>>,
) {
    let (entered_tx, entered_rx) = std_mpsc::sync_channel(1);
    let (release_tx, release_rx) = std_mpsc::sync_channel(1);
    let host_net = Network::client(
        endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
        deployment_roots(),
    );
    let start_task = tokio::spawn(async move {
        App::new()
            .test_identity(SimulatedMeshIdentity::new(
                aid(HOST_A),
                deployment(),
                host_net,
                SECRET,
            ))
            .actor(Counter::default().expose())
            .actor(
                GatedFailingInitActor {
                    entered: Some(entered_tx),
                    release: Some(release_rx),
                }
                .stop_on_shutdown(),
            )
            .start()
            .await
    });

    tokio::task::spawn_blocking(move || {
        entered_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("failing init entered");
    })
    .await
    .expect("init-wait join");

    let gated_ref = caller
        .remote::<Counter>(aid(HOST_A))
        .with_timeout(SHORT_TIMEOUT);
    // DISC-02: discovery must NOT be advertised until local actors.start() commits.
    for _ in 0..3 {
        let outcome = gated_ref.value().await;
        assert!(
            matches!(
                outcome,
                Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
            ),
            "held init() must not advertise discovery prematurely (DISC-02): {outcome:?}"
        );
        sleep(READY_POLL).await;
    }

    release_tx.send(()).expect("release failing init");
    let start_result = start_task.await.expect("start task joins");
    let Err(StartupError::Actor { phase, started, .. }) = start_result else {
        panic!("expected StartupError::Actor, got {start_result:?}");
    };
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    assert_eq!(started.actors().len(), 1);
    assert_eq!(
        started.assessment().retirement(),
        RetirementAssessment::Established
    );

    let after_rollback = caller
        .remote::<Counter>(aid(HOST_A))
        .with_timeout(SHORT_TIMEOUT)
        .value()
        .await;
    assert!(
        matches!(
            after_rollback,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ),
        "post-rollback call must fail Refused(Unreachable): {after_rollback:?}"
    );
}

async fn r16_assert_duplicate_protocol_and_spoofer(
    router_addr: &str,
    caller: &RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>>,
) {
    let dup_addr = reserve_address();
    let dup_net = Network::peer(
        Some(endpoints(&Holder::Recipient, vec![dup_addr])),
        None,
        deployment_roots(),
    );
    let dup_err = App::new()
        .test_identity(SimulatedMeshIdentity::new(
            aid(HOST_A),
            deployment(),
            dup_net,
            SECRET,
        ))
        .actor(Counter::default().expose())
        .actor(TwinCounter::default().expose())
        .start()
        .await;
    let Err(StartupError::DuplicateProtocol {
        protocol, started, ..
    }) = dup_err
    else {
        panic!("expected DuplicateProtocol, got {dup_err:?}");
    };
    assert_eq!(protocol, "Counter");
    assert!(started.actors().is_empty());

    let spoofer = App::new()
        .test_identity(ForgingSpooferIdentity {
            honest_discovery: SimulatedMeshIdentity::new(
                aid(HOST_B),
                deployment(),
                Network::peer(None, None, deployment_roots()),
                SECRET,
            ),
            forged_signer: SimulatedMeshIdentity::new(
                aid(HOST_B),
                deployment(),
                Network::client(
                    endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
                    deployment_roots(),
                ),
                SECRET ^ 1,
            ),
        })
        .actor(Counter::default().expose())
        .start()
        .await
        .expect("spoofer app starts");

    let spoofed_ref = caller
        .remote::<Counter>(aid(HOST_B))
        .with_timeout(SHORT_TIMEOUT);
    timeout(Duration::from_secs(5), async {
        loop {
            match spoofed_ref.increment(1).await {
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_))) => return,
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(RemoteUncertainty::NoReply),
                ) => sleep(READY_POLL).await,
                other => panic!("spoofer reply must fail Uncertain(Unverified): {other:?}"),
            }
        }
    })
    .await
    .expect("caller deterministically observed Uncertain(Unverified) from rogue spoofer");

    spoofer.shutdown().await.expect("spoofer retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r16_startup_activation_gating_duplicate_protocol_and_deterministic_spoofer() {
    timeout(BOUND, async {
        let router_addr = reserve_address();
        let router = start_router_with_retry(&router_addr).await;
        let caller = start_caller_client(CALLER, &router_addr).await;

        r16_assert_gated_init_rollback(&router_addr, &caller).await;
        r16_assert_duplicate_protocol_and_spoofer(&router_addr, &caller).await;

        caller.shutdown().await.expect("caller retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("R16 finishes in bound");
}

// ---------------------------------------------------------------------------
// C-04: Saturated MailboxCapacity::new(1) (effective capacity 2) with 4
//       concurrent calls (1 active + 2 queued + 1 blocked on send), clean
//       Actions::stop() retirement preserving unread_count == 2, Established,
//       NoFailuresFound, LocalCallError::Unread (#2/#3) & Closed (#4), and
//       gen-2 stale-RemoteRef isolation.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct C04GateToken;
type C04GateProtocol = MessageProtocol<MailAddr, C04GateToken>;

#[derive(Clone, Copy, Debug)]
struct C04HoldReply {
    call_id: u64,
    value: u64,
}
type C04ReplyProtocol = MessageProtocol<MailAddr, C04HoldReply>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HoldStopMode {
    StopAfterFirst,
    StayRunning,
}

enum C04Call {
    Hold {
        call_id: u64,
        amount: u64,
        unread: Option<oneshot::Sender<LocalCallError>>,
    },
    Value {
        reply: oneshot::Sender<u64>,
    },
}

struct C04GatedCounter {
    value: u64,
    gate: EstablishedRecipient<C04GateProtocol>,
    replies: EstablishedRecipient<C04ReplyProtocol>,
    mode: HoldStopMode,
}

#[bombay::actor(sends = {
    gate: Vec<EstablishedDelivery<C04GateProtocol>>,
    replies: Vec<EstablishedDelivery<C04ReplyProtocol>>,
})]
impl C04GatedCounter {
    fn receive(&mut self, call: C04Call) -> BehaviorActed<Self> {
        match call {
            C04Call::Hold {
                call_id,
                amount,
                unread,
            } => {
                drop(unread);
                self.value = self.value.saturating_add(amount);
                let actions = match self.mode {
                    HoldStopMode::StopAfterFirst => Actions::stop(),
                    HoldStopMode::StayRunning => Actions::cont(),
                };
                Ok(actions
                    .send_gate(EstablishedDelivery::new(self.gate.clone(), C04GateToken))
                    .send_replies(EstablishedDelivery::new(
                        self.replies.clone(),
                        C04HoldReply {
                            call_id,
                            value: self.value,
                        },
                    )))
            }
            C04Call::Value { reply } => {
                let _sent = reply.send(self.value);
                Ok(Actions::cont())
            }
        }
    }
}

struct C04HostedGated(C04GatedCounter);

impl RegisteredActor for C04HostedGated {
    type Behavior = StopOnShutdown<C04GatedCounter>;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.stop_on_shutdown()
    }

    fn settle_unread(unread: &mut Vec<User<MailAddr, C04Call>>) {
        for envelope in unread {
            if let C04Call::Hold { unread: slot, .. } = &mut envelope.message
                && let Some(tx) = slot.take()
            {
                drop(tx.send(LocalCallError::Unread));
            }
        }
    }
}

struct C04Progress {
    dispatched: watch::Sender<usize>,
    enqueued: watch::Sender<usize>,
    unread_local: AtomicUsize,
    closed_local: AtomicUsize,
    pending: Mutex<BTreeMap<u64, oneshot::Sender<u64>>>,
}

impl C04Progress {
    fn new() -> Arc<Self> {
        let (dispatched, _d_rx) = watch::channel(0_usize);
        let (enqueued, _e_rx) = watch::channel(0_usize);
        Arc::new(Self {
            dispatched,
            enqueued,
            unread_local: AtomicUsize::new(0),
            closed_local: AtomicUsize::new(0),
            pending: Mutex::new(BTreeMap::new()),
        })
    }

    fn record_dispatched(&self) {
        self.dispatched.send_modify(|count| *count += 1);
    }

    fn record_enqueued(&self) {
        self.enqueued.send_modify(|count| *count += 1);
    }

    async fn wait_dispatched(&self, target: usize) {
        let mut rx = self.dispatched.subscribe();
        rx.wait_for(|&count| count >= target)
            .await
            .expect("dispatched watch open");
    }

    async fn wait_enqueued(&self, target: usize) {
        let mut rx = self.enqueued.subscribe();
        rx.wait_for(|&count| count >= target)
            .await
            .expect("enqueued watch open");
    }

    fn register_reply(&self, call_id: u64) -> oneshot::Receiver<u64> {
        let (tx, rx) = oneshot::channel();
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let replaced = pending.insert(call_id, tx);
        assert!(replaced.is_none(), "unique call_id {call_id}");
        rx
    }

    fn deliver_reply(&self, reply: C04HoldReply) {
        let sender = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            pending.remove(&reply.call_id)
        };
        if let Some(tx) = sender {
            let _sent = tx.send(reply.value);
        }
    }
}

static NEXT_C04_ROUND: AtomicU64 = AtomicU64::new(1);
static C04_ROUNDS: OnceLock<Mutex<BTreeMap<u64, Arc<C04Progress>>>> = OnceLock::new();

fn c04_rounds() -> &'static Mutex<BTreeMap<u64, Arc<C04Progress>>> {
    C04_ROUNDS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

struct C04RoundGuard {
    round_id: u64,
    progress: Arc<C04Progress>,
}

impl C04RoundGuard {
    fn register() -> Self {
        let round_id = NEXT_C04_ROUND.fetch_add(1, Ordering::Relaxed);
        let progress = C04Progress::new();
        let mut map = c04_rounds().lock().unwrap_or_else(PoisonError::into_inner);
        map.insert(round_id, Arc::clone(&progress));
        Self { round_id, progress }
    }
}

impl Drop for C04RoundGuard {
    fn drop(&mut self) {
        let mut map = c04_rounds().lock().unwrap_or_else(PoisonError::into_inner);
        map.remove(&self.round_id);
    }
}

struct C04Client<Id: MeshIdentity> {
    caller: RemoteCaller<Id>,
}

impl<Id: MeshIdentity> Clone for C04Client<Id> {
    fn clone(&self) -> Self {
        Self {
            caller: self.caller.clone(),
        }
    }
}

impl<Id: MeshIdentity> From<RemoteCaller<Id>> for C04Client<Id> {
    fn from(caller: RemoteCaller<Id>) -> Self {
        Self { caller }
    }
}

impl<Id: MeshIdentity> AsRef<RemoteCaller<Id>> for C04Client<Id> {
    fn as_ref(&self) -> &RemoteCaller<Id> {
        &self.caller
    }
}

impl<Id: MeshIdentity> fmt::Debug for C04Client<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("C04Client")
            .field("caller", &self.caller)
            .finish()
    }
}

impl<Id: MeshIdentity> C04Client<Id> {
    async fn hold(
        &self,
        round_id: u64,
        call_id: u64,
        amount: u64,
    ) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("hold", (round_id, call_id, amount)).await
    }

    async fn value(&self) -> Result<u64, RemoteCallError<Id::Error>> {
        self.caller.call("value", ()).await
    }
}

impl RemoteProtocol for C04HostedGated {
    const PROTOCOL: &'static str = "C04HostedGated";
    type RemoteClient<Id: MeshIdentity> = C04Client<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        match method {
            "hold" | "value" => Some(OperationPermission::Send),
            _ => None,
        }
    }
}

impl RemoteActor for C04HostedGated {
    async fn dispatch(
        actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        match call.method() {
            "hold" => {
                let (round_id, call_id, amount): (u64, u64, u64) =
                    call.arguments().map_err(DispatchError::Arguments)?;
                let progress = {
                    let map = c04_rounds().lock().unwrap_or_else(PoisonError::into_inner);
                    Arc::clone(map.get(&round_id).expect("registered C-04 round"))
                };
                let mut reply_rx = progress.register_reply(call_id);
                let (unread_tx, unread_rx) = oneshot::channel();
                progress.record_dispatched();
                if let Err(local_err) = calls::local(actor)
                    .send(C04Call::Hold {
                        call_id,
                        amount,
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
            "value" => {
                let (reply_tx, reply_rx) = oneshot::channel();
                calls::local(actor)
                    .send(C04Call::Value { reply: reply_tx })
                    .await?;
                let value = reply_rx
                    .await
                    .map_err(|_dropped| DispatchError::Local(LocalCallError::Unanswered))?;
                CallOutput::encode(&value).map_err(DispatchError::Output)
            }
            other => Err(DispatchError::UnknownMethod(other.into())),
        }
    }
}

async fn await_c04_ready(
    client: &bombay::remote::RemoteRef<C04HostedGated, SimulatedMeshIdentity>,
) {
    timeout(BOUND, async {
        loop {
            match client.value().await {
                Ok(value) => {
                    assert_eq!(value, 0);
                    return;
                }
                Err(
                    RemoteCallError::Refused(RemoteRefusal::Unreachable)
                    | RemoteCallError::Uncertain(
                        RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                    ),
                ) => sleep(READY_POLL).await,
                Err(other) => panic!("unexpected C-04 readiness error: {other:?}"),
            }
        }
    })
    .await
    .expect("C-04 route ready");
}

async fn c04_verify_gen2_isolation(
    router_addr: &str,
    caller: &RunningApp<(), (), bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>>,
    stale_gen1_cached: &bombay::remote::RemoteRef<C04HostedGated, SimulatedMeshIdentity>,
) {
    let gen2_builder = App::new().test_identity(SimulatedMeshIdentity::new(
        aid(HOST_A),
        deployment(),
        Network::client(
            endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
            deployment_roots(),
        ),
        SECRET,
    ));
    let gen2_gate = gen2_builder
        .external::<C04GateProtocol>()
        .expect("gen-2 gate");
    let gen2_replies = gen2_builder
        .external::<C04ReplyProtocol>()
        .expect("gen-2 replies");
    let host_gen2 = gen2_builder
        .actor(
            C04HostedGated(C04GatedCounter {
                value: 0,
                gate: gen2_gate.recipient(),
                replies: gen2_replies.recipient(),
                mode: HoldStopMode::StayRunning,
            })
            .expose(),
        )
        .start()
        .await
        .expect("gen-2 host starts");

    let fresh_gen2 = caller.remote::<C04HostedGated>(aid(HOST_A));
    await_c04_ready(&fresh_gen2).await;

    // Under #475 shared Mesh RouteCache (Joel Decision 3a), once fresh_gen2 learns gen-2's
    // advertisement, the previously held RemoteRef dynamically routes to gen-2 without ceremony.
    assert_eq!(
        stale_gen1_cached
            .value()
            .await
            .expect("held RemoteRef dynamically routes to gen-2 via shared RouteCache"),
        0
    );
    assert_eq!(
        fresh_gen2.value().await.expect("gen-2 counter remains 0"),
        0
    );
    host_gen2.shutdown().await.expect("gen-2 retires");
}

struct C04Gen1Fixture {
    host: RunningApp<
        (bombay::remote::Exposed<C04HostedGated>, ()),
        (),
        bombay::remote::ConfiguredIdentity<SimulatedMeshIdentity>,
    >,
    gate: bombay::ExternalActor<C04GateProtocol>,
    prefilled: usize,
    reply_router: tokio::task::JoinHandle<()>,
}

async fn c04_start_gen1_fixture(router_addr: &str, progress: &Arc<C04Progress>) -> C04Gen1Fixture {
    let host_builder = App::new()
        .mailbox_capacity(MailboxCapacity::new(1).expect("positive capacity"))
        .test_identity(SimulatedMeshIdentity::new(
            aid(HOST_A),
            deployment(),
            Network::client(
                endpoints(&Holder::Recipient, vec![router_addr.to_owned()]),
                deployment_roots(),
            ),
            SECRET,
        ));
    let gate = host_builder
        .external::<C04GateProtocol>()
        .expect("gate external actor");
    let gate_recipient = gate.recipient();
    let mut prefilled = 0_usize;
    while gate.try_send(&gate_recipient, C04GateToken).is_ok() {
        prefilled += 1;
    }
    assert!(matches!(
        gate.try_send(&gate_recipient, C04GateToken),
        Err(TrySendError::Full(_))
    ));
    let mut replies_ext = host_builder
        .external::<C04ReplyProtocol>()
        .expect("reply external actor");
    let reply_recipient = replies_ext.recipient();
    let reply_progress = Arc::clone(progress);
    let reply_router = tokio::spawn(async move {
        while let Some(envelope) = replies_ext.receive().await {
            reply_progress.deliver_reply(envelope.message);
        }
    });
    let host = host_builder
        .actor(
            C04HostedGated(C04GatedCounter {
                value: 0,
                gate: gate_recipient,
                replies: reply_recipient,
                mode: HoldStopMode::StopAfterFirst,
            })
            .expose(),
        )
        .start()
        .await
        .expect("gen-1 host starts");
    C04Gen1Fixture {
        host,
        gate,
        prefilled,
        reply_router,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c04_saturated_mailbox_shutdown_and_restart_isolation() {
    timeout(BOUND, async {
        let router_addr = reserve_address();
        let router = start_router_with_retry(&router_addr).await;

        let round = C04RoundGuard::register();
        let mut gen1 = c04_start_gen1_fixture(&router_addr, &round.progress).await;

        let caller = start_caller_client(CALLER, &router_addr).await;
        let stale_ref = caller
            .remote::<C04HostedGated>(aid(HOST_A))
            .with_timeout(Duration::from_secs(10));
        await_c04_ready(&stale_ref).await;

        let stale_gen1_cached = caller
            .remote::<C04HostedGated>(aid(HOST_A))
            .with_timeout(SHORT_TIMEOUT);
        assert_eq!(stale_gen1_cached.value().await.expect("cache gen-1"), 0);

        let mut in_flight = JoinSet::new();
        for call_id in 1_u64..=4 {
            let client = stale_ref.clone();
            let round_id = round.round_id;
            in_flight.spawn(async move { client.hold(round_id, call_id, 1).await });
        }
        round.progress.wait_enqueued(3).await;
        round.progress.wait_dispatched(4).await;
        sleep(Duration::from_millis(50)).await;
        assert_eq!(*round.progress.enqueued.borrow(), 3);
        assert_eq!(*round.progress.dispatched.borrow(), 4);

        let shutdown_task = tokio::spawn(gen1.host.shutdown_with_report());
        for _ in 0..=gen1.prefilled {
            let C04GateToken = gen1
                .gate
                .receive()
                .await
                .expect("gate token arrives")
                .message;
        }
        let report = shutdown_task
            .await
            .expect("shutdown task joins")
            .expect("gen-1 shuts down cleanly");
        gen1.reply_router.abort();

        assert_eq!(report.actors().len(), 1);
        assert_eq!(report.actors()[0].unread_count(), 2);
        assert_eq!(
            report.actors()[0].retirement().retirement(),
            RetirementAssessment::Established
        );
        assert_eq!(
            report.actors()[0].retirement().failures(),
            ActorFailureAssessment::NoFailuresFound
        );

        let mut completed = 0_usize;
        let mut uncertain = 0_usize;
        while let Some(joined) = in_flight.join_next().await {
            match joined.expect("caller task joins") {
                Ok(1) => completed += 1,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply)) => uncertain += 1,
                other => panic!("unexpected C-04 call settlement: {other:?}"),
            }
        }
        assert_eq!(completed, 1);
        assert_eq!(uncertain, 3);
        assert_eq!(round.progress.unread_local.load(Ordering::Acquire), 2);
        assert_eq!(round.progress.closed_local.load(Ordering::Acquire), 1);

        c04_verify_gen2_isolation(&router_addr, &caller, &stale_gen1_cached).await;

        caller.shutdown().await.expect("caller retires");
        router.shutdown().await.expect("router retires");
    })
    .await
    .expect("C-04 finishes in bound");
}
