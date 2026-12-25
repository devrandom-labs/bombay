//! Deterministic `ClusterSimulator` backend for the shared `SIM-09` parity suite.
//!
//! Runs real [`ClusterSimulator`], [`TransportPort`], [`ReplayWindow`],
//! [`RequestSequence`], [`SimulatedMeshIdentity`], wire `envelope` encode/decode,
//! and synchronous direct [`bombay_engine::Driver`] actors with zero Tokio runtime.

use core::cell::RefCell;
use core::convert::Infallible;
use core::fmt::Debug;
use core::future::{Future, poll_fn};
use core::num::{NonZeroU64, NonZeroUsize};
use core::ops::ControlFlow;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;
use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, InitializationTurn, Interpretation, MailAddr,
    MessageProtocol, Never, NoBirths, SourceCustody, User,
};
use bombay_engine::{
    ActionsOf, ActiveEnvironment, Completion, Driver, DriverError, DriverRetirement, Environment,
};
use serde_json::{Value, json};
use timers::TimerQueue;

use crate::domain::auth::{ReplayWindow, RequestSequence};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorizationDenial, CallerSession, CompatibilityRefusal,
    CompatibilityRequirement, DeploymentId, NodeAdvertisement, Operation, OperationName,
    OperationPermission, PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    RequestScope, RuntimeSessionId, ScopedActorId, TenantId, VerificationContext,
    VerificationInput, check_compatibility,
};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::remote::{CredentialSource, MeshIdentity, Network};
use crate::remote_adapter::envelope;
use crate::sim::{
    ClusterSimulator, DropReason, HostId, HostInput, HostStep, LinkState, PacketAction, PacketId,
    ScenarioEvent, ScenarioInput, SimHost,
};
use crate::testing::SimulatedMeshIdentity;

use super::scenario::{
    CallSettlement, IsolationDomain, ParityCase, ParityRunner, ParityTranscript,
    RuntimeEpochTransition,
};

const HOST_ID: HostId = HostId::new(0);
const CALLER_ID: HostId = HostId::new(1);
const ADMIN_ID: HostId = HostId::new(2);

pub(super) const SECRET: u64 = 0x5eed;
pub(super) const FORGED_SECRET: u64 = SECRET ^ 1;
pub(super) const PACKET_LIMIT: NonZeroUsize = NonZeroUsize::new(64).expect("positive packet limit");
pub(super) const REPLAY_CAPACITY: NonZeroUsize =
    NonZeroUsize::new(16).expect("positive replay capacity");
pub(super) const CALL_DEADLINE: Duration = Duration::from_secs(5);

pub(super) const PRIMARY_PROTOCOL: &str = "Counter";
pub(super) const SIBLING_PROTOCOL: &str = "SiblingCounter";

/// Deterministic simulator implementation of [`ParityRunner`].
pub(super) struct SimRunner;

impl ParityRunner for SimRunner {
    fn execute(&self, case: ParityCase) -> ParityTranscript {
        match case {
            ParityCase::AuthorizedRoundTrip => run_authorized_round_trip(),
            ParityCase::AuthenticatedDenialPreservesState => run_authenticated_denial(),
            ParityCase::ForgedProofYieldsUncertainAndNoMutation => run_forged_proof(),
            ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic => {
                run_volatile_restart()
            }
            ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress => run_authorized_stop(),
            ParityCase::LostLinkYieldsUncertainAndPreservesCustody => run_lost_link(),
            ParityCase::SaturatedShutdownAndStaleReplayIsolation => run_saturated_shutdown(),
        }
    }
}

pub(super) fn poll_immediate<Output>(future: impl Future<Output = Output>) -> Output {
    let mut pinned = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match pinned.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("simulated identity operation must settle synchronously"),
    }
}

pub(super) fn sim_deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-parity")).expect("valid deployment")
}

pub(super) fn sim_network() -> Network {
    Network::peer(None, None, CredentialSource::Base64(Box::from("")))
}

pub(super) fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol")
}

pub(super) fn actor_name(name: &str) -> ActorName {
    ActorName::try_from(Box::<str>::from(name)).expect("valid actor")
}

pub(super) fn operation_name(name: &str) -> OperationName {
    OperationName::try_from(Box::<str>::from(name)).expect("valid operation")
}

/// The protocol, which is also the actor name, and the operation of one simulated remote call.
pub(super) struct SimRoute<'name> {
    pub(super) protocol: &'name str,
    pub(super) operation: &'name str,
    pub(super) permission: OperationPermission,
}

pub(super) fn request_binding(
    caller: &Endpoint,
    target: &Endpoint,
    route: &SimRoute<'_>,
    sequence: u64,
) -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: PrincipalAid::from(caller.node().clone()),
            runtime: caller.session().clone(),
        },
        deployment: sim_deployment(),
        scope: RequestScope {
            tenant: TenantId::default(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(target.node().clone()),
                name: actor_name(route.protocol),
            },
            protocol: protocol_name(route.protocol),
            operation: Operation {
                name: operation_name(route.operation),
                permission: route.permission,
            },
        },
        target: ActorHost {
            node: target.node().clone(),
            runtime: target.session().clone(),
            generation: 0,
        },
        sequence,
        grant_issuer: PrincipalAid::from(target.node().clone()),
        authority_revision: 0,
        forwarding: None,
    }
}

pub(super) fn signed_datagram(
    signer: &SimulatedMeshIdentity,
    protected: &[u8],
    subject: ProofSubject<'_>,
) -> Datagram {
    let proof = poll_immediate(signer.protect(ProtectionInput { protected, subject }))
        .expect("the simulated identity signs every payload");
    Datagram::new(Arc::from(protected), Arc::from(proof))
}

/// Whether the proof of `datagram` covers exactly the request `binding`.
pub(super) fn proves_request(
    identity: &SimulatedMeshIdentity,
    datagram: &Datagram,
    binding: &RequestBinding,
) -> bool {
    let deployment = sim_deployment();
    poll_immediate(identity.verify(VerificationInput {
        protected: datagram.protected(),
        proof: datagram.proof(),
        context: VerificationContext::InboundRequest {
            deployment: &deployment,
        },
    }))
    .is_ok_and(|claims| claims.request_binding() == Some(binding))
}

/// Whether the proof of `datagram` covers a reply to exactly the request `binding`.
pub(super) fn proves_reply(
    identity: &SimulatedMeshIdentity,
    datagram: &Datagram,
    binding: &RequestBinding,
) -> bool {
    poll_immediate(identity.verify(VerificationInput {
        protected: datagram.protected(),
        proof: datagram.proof(),
        context: VerificationContext::Expected(ProofSubject::Reply(binding)),
    }))
    .is_ok_and(|claims| claims.request_binding() == Some(binding))
}

// ---------------------------------------------------------------------------
// Synchronous direct bombay_engine::Driver actor
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub(super) enum SimActorCommand {
    Increment(u64),
    IncrementAndStop(u64),
    StopControl,
    ReadValue,
}

struct SimCounterBehavior {
    value: u64,
}

impl Behavior for SimCounterBehavior {
    type Protocol = MessageProtocol<MailAddr, SimActorCommand>;
    type Event = User<MailAddr, SimActorCommand>;
    type Sends = Vec<u64>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            SimActorCommand::Increment(by) => {
                self.value = self.value.saturating_add(by);
                Ok(Actions::cont().with_send(self.value))
            }
            SimActorCommand::IncrementAndStop(by) => {
                self.value = self.value.saturating_add(by);
                Ok(Actions::stop().with_send(self.value))
            }
            SimActorCommand::StopControl => Ok(Actions::stop().with_send(self.value)),
            SimActorCommand::ReadValue => Ok(Actions::cont().with_send(self.value)),
        }
    }
}

struct SimCounterEnv {
    inbox: Rc<RefCell<Option<SimActorCommand>>>,
    last_reply: Rc<RefCell<Option<u64>>>,
}

impl ActiveEnvironment<SimCounterBehavior> for SimCounterEnv {
    type Settlement = Vec<Never>;
    type Residual = Vec<Self::Settlement>;
    type RetirementRequest = Never;

    async fn next(
        &mut self,
    ) -> ControlFlow<Self::RetirementRequest, Option<<SimCounterBehavior as Behavior>::Event>> {
        let inbox = Rc::clone(&self.inbox);
        poll_fn(move |_context| {
            let next_cmd = inbox.borrow_mut().take();
            match next_cmd {
                Some(command) => {
                    Poll::Ready(ControlFlow::Continue(Some(User::new(MailAddr(1), command))))
                }
                None => Poll::Pending,
            }
        })
        .await
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "defer trait-port work until the future is polled"
    )]
    async fn next_source(
        &mut self,
    ) -> ControlFlow<Self::RetirementRequest, Option<<SimCounterBehavior as Behavior>::Event>> {
        ControlFlow::Continue(None)
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "defer trait-port work until the future is polled"
    )]
    async fn apply(
        &mut self,
        actions: &mut Option<ActionsOf<SimCounterBehavior>>,
        received: &mut Option<Interpretation<Self::Settlement>>,
    ) {
        if received.is_some() {
            return;
        }
        if let Some(actions) = actions.take() {
            assert!(actions.creates.is_empty());
            if let Some(&reply) = actions.sends.last() {
                *self.last_reply.borrow_mut() = Some(reply);
            }
            *received = Some(Interpretation::Complete(Vec::new()));
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "defer trait-port work until the future is polled"
    )]
    async fn offer_next(
        &mut self,
        settlement: &mut Option<Self::Settlement>,
        received: &mut Option<SourceCustody<Self::Settlement>>,
    ) {
        if received.is_some() {
            return;
        }
        if let Some(settlement) = settlement.take() {
            *received = Some(SourceCustody::Exhausted(settlement));
        }
    }

    fn publish(&mut self) -> ControlFlow<Self::RetirementRequest, ()> {
        ControlFlow::Continue(())
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "defer trait-port work until the future is polled"
    )]
    async fn retire(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<SimCounterBehavior>>,
        interpretation: &mut Option<Interpretation<Self::Settlement>>,
        source: &mut Option<SourceCustody<Self::Settlement>>,
        source_index: &mut Option<usize>,
        ingress: &mut Option<
            ControlFlow<Self::RetirementRequest, Option<<SimCounterBehavior as Behavior>::Event>>,
        >,
        settlements: &mut Option<Vec<Self::Settlement>>,
        received: &mut Option<Self::Residual>,
    ) {
        if received.is_some()
            || actions.is_some()
            || interpretation.is_some()
            || source.is_some()
            || source_index.is_some()
            || ingress.is_some()
        {
            return;
        }
        if environment.is_none() {
            return;
        }
        if let Some(settlements) = settlements.take() {
            *received = Some(settlements);
            *environment = None;
        }
    }
}

impl Environment<SimCounterBehavior> for SimCounterEnv {
    type Active = Self;
    type Settlement = Vec<Never>;
    type RetirementRequest = Never;
    type Error = Infallible;
    type Residual = Vec<Self::Settlement>;

    async fn activate(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<SimCounterBehavior>>,
        received: &mut Option<
            Result<(Self::Active, Interpretation<Self::Settlement>), (Self::Error, Self::Residual)>,
        >,
    ) {
        if received.is_some() {
            return;
        }
        let Some(active) = environment.take() else {
            return;
        };
        let Some(actions) = actions.take() else {
            return;
        };
        assert_eq!(actions.sends, [] as [u64; 0]);
        assert!(actions.creates.is_empty());
        *received = Some(Ok((active, Interpretation::Complete(Vec::new()))));
    }

    async fn retire(
        environment: &mut Option<Self>,
        actions: &mut Option<ActionsOf<SimCounterBehavior>>,
        received: &mut Option<Self::Residual>,
    ) {
        if received.is_some() {
            return;
        }
        let _ = environment.take();
        let _ = actions.take();
        *received = Some(Vec::new());
    }
}

type CounterRetirement =
    DriverRetirement<SimCounterBehavior, Vec<Vec<Never>>, DriverError<Never, Infallible>, Never>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum GateState {
    Open,
    Held,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum EffectClass {
    Mutation,
    ReadOnly,
}

impl SimActorCommand {
    const fn effect_class(self) -> EffectClass {
        match self {
            Self::Increment(_) | Self::IncrementAndStop(_) => EffectClass::Mutation,
            Self::StopControl | Self::ReadValue => EffectClass::ReadOnly,
        }
    }
}

pub(super) struct QueuedRequest {
    pub(super) from: Endpoint,
    pub(super) binding: RequestBinding,
    pub(super) command: SimActorCommand,
    pub(super) call_id: Option<u32>,
}

pub(super) struct ActorDelivery {
    pub(super) reply_to: Endpoint,
    pub(super) binding: RequestBinding,
    pub(super) call_id: Option<u32>,
    pub(super) effect_class: EffectClass,
    pub(super) value: u64,
}

pub(super) enum AdmitOutcome {
    Applied(Box<ActorDelivery>),
    Queued,
    SaturatedOverflow,
    Retired,
}

pub(super) struct SimActorSlot {
    driver: Option<Driver<SimCounterBehavior, SimCounterEnv>>,
    retirement: Option<Result<CounterRetirement, Driver<SimCounterBehavior, SimCounterEnv>>>,
    inbox: Rc<RefCell<Option<SimActorCommand>>>,
    last_reply: Rc<RefCell<Option<u64>>>,
    mailbox_capacity: usize,
    gate: GateState,
    held_active: Option<QueuedRequest>,
    queued: VecDeque<QueuedRequest>,
    unread_on_stop: usize,
    overflow_refused: usize,
    final_value: u64,
}

impl SimActorSlot {
    pub(super) fn boot(mailbox_capacity: usize, gate: GateState) -> Self {
        let inbox = Rc::new(RefCell::new(None));
        let last_reply = Rc::new(RefCell::new(None));
        let behavior = SimCounterBehavior { value: 0 };
        let env = SimCounterEnv {
            inbox: Rc::clone(&inbox),
            last_reply: Rc::clone(&last_reply),
        };
        let mut slot = Self {
            driver: Some(Driver::new(behavior, env)),
            retirement: None,
            inbox,
            last_reply,
            mailbox_capacity,
            gate,
            held_active: None,
            queued: VecDeque::new(),
            unread_on_stop: 0,
            overflow_refused: 0,
            final_value: 0,
        };
        // Drive init -> activate -> publish -> parked at first next().
        slot.poll_driver();
        assert!(slot.driver.is_some(), "actor must remain active after boot");
        slot
    }

    fn poll_driver(&mut self) {
        let mut context = Context::from_waker(Waker::noop());
        {
            let mut run = pin!(Driver::receive_run(&mut self.driver, &mut self.retirement));
            let _poll = run.as_mut().poll(&mut context);
        }
        if let Some(Ok(retired)) = self.retirement.as_ref() {
            assert_eq!(
                retired.disposition.as_ref().ok(),
                Some(&Completion::Stopped)
            );
            self.final_value = retired.behavior.value;
            self.unread_on_stop = self.unread_on_stop.saturating_add(self.queued.len());
            self.queued.clear();
        }
    }

    fn execute_one(&mut self, command: SimActorCommand) -> Option<u64> {
        self.driver.as_ref()?;
        *self.inbox.borrow_mut() = Some(command);
        self.poll_driver();
        let value = self.last_reply.borrow_mut().take();
        if let Some(val) = value {
            self.final_value = val;
        }
        value
    }

    pub(super) fn hold_gate(&mut self, mailbox_capacity: usize) {
        self.gate = GateState::Held;
        self.mailbox_capacity = mailbox_capacity;
    }

    pub(super) fn admit(&mut self, request: QueuedRequest) -> AdmitOutcome {
        if self.driver.is_none() {
            self.overflow_refused = self.overflow_refused.saturating_add(1);
            return AdmitOutcome::Retired;
        }
        match self.gate {
            GateState::Open => {
                let effect_class = request.command.effect_class();
                let Some(value) = self.execute_one(request.command) else {
                    return AdmitOutcome::Retired;
                };
                AdmitOutcome::Applied(Box::new(ActorDelivery {
                    reply_to: request.from,
                    binding: request.binding,
                    call_id: request.call_id,
                    effect_class,
                    value,
                }))
            }
            GateState::Held => {
                if self.held_active.is_none() {
                    self.held_active = Some(request);
                    AdmitOutcome::Queued
                } else if self.queued.len() < self.mailbox_capacity {
                    self.queued.push_back(request);
                    AdmitOutcome::Queued
                } else {
                    self.overflow_refused = self.overflow_refused.saturating_add(1);
                    AdmitOutcome::SaturatedOverflow
                }
            }
        }
    }

    fn release_gate(&mut self) -> Vec<ActorDelivery> {
        self.gate = GateState::Open;
        let mut replies = Vec::new();
        if let Some(active) = self.held_active.take() {
            let effect_class = active.command.effect_class();
            if let Some(value) = self.execute_one(active.command) {
                replies.push(ActorDelivery {
                    reply_to: active.from,
                    binding: active.binding,
                    call_id: active.call_id,
                    effect_class,
                    value,
                });
            }
        }
        while self.driver.is_some() {
            let Some(next_req) = self.queued.pop_front() else {
                break;
            };
            let effect_class = next_req.command.effect_class();
            if let Some(value) = self.execute_one(next_req.command) {
                replies.push(ActorDelivery {
                    reply_to: next_req.from,
                    binding: next_req.binding,
                    call_id: next_req.call_id,
                    effect_class,
                    value,
                });
            }
        }
        replies
    }

    fn lifecycle(&self) -> ActorLifecycle {
        if self.driver.is_some() {
            ActorLifecycle::Active
        } else {
            ActorLifecycle::Retired
        }
    }

    fn value(&mut self) -> u64 {
        if self.driver.is_some()
            && self.gate == GateState::Open
            && let Some(val) = self.execute_one(SimActorCommand::ReadValue)
        {
            return val;
        }
        self.final_value
    }
}

// ---------------------------------------------------------------------------
// ClusterSimulator SimHost combining real wire envelope, SimulatedMeshIdentity,
// ReplayWindow, RequestSequence, and Driver-backed actors
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub(super) enum SimHostPolicy {
    Standard,
    DenyPrimaryIncrement,
    StopRequiresAdmin,
    SaturatedGatedGen1,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CallerGrantState {
    Authorized,
    Revoked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReplayEnforcement {
    Enforced,
    BypassedForInversion,
}

#[derive(Clone, Debug)]
pub(super) struct ParitySimConfig {
    pub(super) policy: SimHostPolicy,
    pub(super) admin_principal: Option<PrincipalAid>,
    pub(super) replay_enforcement: ReplayEnforcement,
}

impl ParitySimConfig {
    pub(super) const fn standard() -> Self {
        Self {
            policy: SimHostPolicy::Standard,
            admin_principal: None,
            replay_enforcement: ReplayEnforcement::Enforced,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) enum ProofAuthenticity {
    Authentic,
    Forged,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum CallTargetActor {
    Primary,
    Sibling,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum CallMethod {
    Increment(u64),
    HoldAndStop(u64),
    IncrementAndStop(u64),
    TriggerStop,
    Value,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ActorLifecycle {
    Active,
    Retired,
}

#[derive(Clone, Debug)]
pub(super) struct CompatibilityProbe {
    pub(super) call_id: u32,
    pub(super) advertisement: NodeAdvertisement,
    pub(super) required_protocol: ProtocolName,
    pub(super) wire_version: NonZeroU64,
    pub(super) schema_version: NonZeroU64,
}

#[derive(Clone, Debug)]
pub(super) struct OutboundCallSpec {
    pub(super) target: Endpoint,
    pub(super) actor: CallTargetActor,
    pub(super) method: CallMethod,
    pub(super) authenticity: ProofAuthenticity,
    pub(super) binding_runtime_override: Option<RuntimeSessionId>,
    pub(super) call_id: Option<u32>,
    pub(super) compatibility: Option<Box<CompatibilityProbe>>,
}

impl OutboundCallSpec {
    pub(super) fn authentic(target: Endpoint, actor: CallTargetActor, method: CallMethod) -> Self {
        Self {
            target,
            actor,
            method,
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
            call_id: None,
            compatibility: None,
        }
    }
}

#[derive(Debug)]
pub(super) enum ParitySimInput {
    SendCall(OutboundCallSpec),
    HoldPrimaryGate { capacity: usize },
    ReleasePrimaryGate,
    SetCallerGrant(CallerGrantState),
    ScheduleTimer { id: u8, at: Duration },
    ReadState,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum ParitySimObservation {
    CallSettled {
        sequence: u64,
        settlement: CallSettlement,
    },
    CampaignCallSettled {
        call_id: u32,
        settlement: CallSettlement,
    },
    CallIncompatible {
        call_id: u32,
        refusal: CompatibilityRefusal,
    },
    UnverifiedInbound {
        call_id: u32,
    },
    MailboxSaturated {
        call_id: u32,
    },
    EffectApplied {
        call_id: u32,
        value: u64,
    },
    ReplayRejected,
    ReceiptLost {
        sequence: u64,
    },
    HostState {
        primary: u64,
        sibling: u64,
        primary_lifecycle: ActorLifecycle,
        unread_on_stop: usize,
        overflow_refused: usize,
    },
    TimerFired(u8),
    StaleOrInvalidDropped,
}

struct ObservedHostState {
    primary: u64,
    sibling: u64,
    primary_lifecycle: ActorLifecycle,
    unread_on_stop: usize,
    overflow_refused: usize,
}

struct OutstandingCall {
    binding: RequestBinding,
    deadline: Duration,
    call_id: Option<u32>,
}

pub(super) struct ParitySimHost {
    endpoint: Endpoint,
    now: Duration,
    policy: SimHostPolicy,
    caller_grant: CallerGrantState,
    replay_enforcement: ReplayEnforcement,
    admin_principal: Option<PrincipalAid>,
    identity: SimulatedMeshIdentity,
    forged_identity: SimulatedMeshIdentity,
    sequence: RequestSequence,
    replay: ReplayWindow,
    timers: TimerQueue<Duration, u8, u8>,
    primary: SimActorSlot,
    sibling: SimActorSlot,
    outstanding: BTreeMap<u64, OutstandingCall>,
}

impl ParitySimHost {
    fn authorize_inbound_policy(
        &self,
        binding: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.caller_grant == CallerGrantState::Revoked {
            return Err(AuthorizationDenial::Forbidden);
        }
        match self.policy {
            SimHostPolicy::Standard | SimHostPolicy::SaturatedGatedGen1 => Ok(()),
            SimHostPolicy::DenyPrimaryIncrement => {
                if binding.scope.protocol.as_str() == PRIMARY_PROTOCOL
                    && binding.scope.operation.name.as_str() == "increment"
                {
                    Err(AuthorizationDenial::Forbidden)
                } else {
                    Ok(())
                }
            }
            SimHostPolicy::StopRequiresAdmin => {
                if binding.scope.operation.permission == OperationPermission::Stop
                    && self.admin_principal.as_ref() != Some(&binding.caller.principal)
                {
                    Err(AuthorizationDenial::Forbidden)
                } else {
                    Ok(())
                }
            }
        }
    }

    fn build_binding(&mut self, spec: &OutboundCallSpec) -> RequestBinding {
        let sequence = self
            .sequence
            .issue()
            .expect("simulator sequence never exhausts");
        let (protocol, operation, permission) = match (spec.actor, spec.method) {
            (CallTargetActor::Primary, CallMethod::Increment(_)) => {
                (PRIMARY_PROTOCOL, "increment", OperationPermission::Send)
            }
            (CallTargetActor::Primary, CallMethod::HoldAndStop(_)) => {
                (PRIMARY_PROTOCOL, "hold", OperationPermission::Send)
            }
            (CallTargetActor::Primary, CallMethod::IncrementAndStop(_)) => (
                PRIMARY_PROTOCOL,
                "increment_and_stop",
                OperationPermission::Send,
            ),
            (CallTargetActor::Primary, CallMethod::TriggerStop) => {
                (PRIMARY_PROTOCOL, "trigger_stop", OperationPermission::Stop)
            }
            (CallTargetActor::Primary, CallMethod::Value) => {
                (PRIMARY_PROTOCOL, "value", OperationPermission::Send)
            }
            (CallTargetActor::Sibling, CallMethod::Increment(_)) => {
                (SIBLING_PROTOCOL, "increment", OperationPermission::Send)
            }
            (CallTargetActor::Sibling, CallMethod::Value) => {
                (SIBLING_PROTOCOL, "value", OperationPermission::Send)
            }
            (
                CallTargetActor::Sibling,
                CallMethod::HoldAndStop(_)
                | CallMethod::IncrementAndStop(_)
                | CallMethod::TriggerStop,
            ) => {
                panic!("sibling only supports increment and value")
            }
        };
        let route = SimRoute {
            protocol,
            operation,
            permission,
        };
        let mut binding = request_binding(&self.endpoint, &spec.target, &route, sequence);
        if let Some(runtime) = &spec.binding_runtime_override {
            binding.target.runtime = runtime.clone();
        }
        binding
    }

    fn send_call(
        &mut self,
        spec: &OutboundCallSpec,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        if let Some(probe) = &spec.compatibility {
            let deployment = sim_deployment();
            let tenant = TenantId::default();
            let requirement = CompatibilityRequirement {
                deployment: &deployment,
                tenant: &tenant,
                wire_version: probe.wire_version,
                protocol: &probe.required_protocol,
                schema_version: probe.schema_version,
            };
            if let Err(refusal) = check_compatibility(&probe.advertisement, &requirement) {
                step.observe(ParitySimObservation::CallIncompatible {
                    call_id: probe.call_id,
                    refusal,
                });
                return;
            }
        }
        let binding = self.build_binding(spec);
        let args = encode_call_args(spec.method, spec.call_id);
        let protected = envelope::encode_request(&binding, &args).expect("encode request");
        let signer = match spec.authenticity {
            ProofAuthenticity::Authentic => &self.identity,
            ProofAuthenticity::Forged => &self.forged_identity,
        };
        let datagram = signed_datagram(signer, &protected, ProofSubject::Request(&binding));
        match step.try_send(&spec.target, datagram) {
            Handoff::Enqueued => {
                self.outstanding.insert(
                    binding.sequence,
                    OutstandingCall {
                        binding,
                        deadline: self.now + CALL_DEADLINE,
                        call_id: spec.call_id,
                    },
                );
            }
            Handoff::Uncertain { .. } => {
                step.observe(ParitySimObservation::ReceiptLost {
                    sequence: binding.sequence,
                });
                self.outstanding.insert(
                    binding.sequence,
                    OutstandingCall {
                        binding,
                        deadline: self.now + CALL_DEADLINE,
                        call_id: spec.call_id,
                    },
                );
            }
            Handoff::Refused { .. } => {
                emit_settlement(
                    step,
                    binding.sequence,
                    spec.call_id,
                    CallSettlement::RefusedPreSend,
                );
            }
        }
    }

    fn send_reply(
        &self,
        to: &Endpoint,
        binding: &RequestBinding,
        value: u64,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let output = Value::from(value);
        let protected = envelope::encode_reply(binding, &output).expect("encode reply");
        let datagram = signed_datagram(&self.identity, &protected, ProofSubject::Reply(binding));
        if matches!(step.try_send(to, datagram), Handoff::Uncertain { .. }) {
            step.observe(ParitySimObservation::ReceiptLost {
                sequence: binding.sequence,
            });
        }
    }

    fn send_denial(
        &self,
        to: &Endpoint,
        binding: &RequestBinding,
        denial: AuthorizationDenial,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let protected = denial.protected_bytes();
        let datagram = signed_datagram(&self.identity, protected, ProofSubject::Denial(binding));
        let _handoff = step.try_send(to, datagram);
    }

    fn handle_inbound_packet(
        &mut self,
        from: &Endpoint,
        datagram: &Datagram,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        // First check if this packet is an authenticated denial or reply to an outstanding call.
        if self.try_settle_outstanding(datagram, step) {
            return;
        }
        // Otherwise treat as inbound call request.
        let Ok(decoded) = envelope::decode_request(datagram.protected()) else {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        };
        let binding = decoded.binding;
        let Some(arguments) = decoded.arguments.as_json() else {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        };
        let call_id = extract_call_id(arguments);
        if binding.deployment != sim_deployment()
            || binding.target.node != *self.endpoint.node()
            || binding.target.runtime != *self.endpoint.session()
            || binding.target.generation != 0
        {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        }
        if !proves_request(&self.identity, datagram, &binding) {
            observe_unverified(step, call_id);
            return;
        }
        // Check replay window BEFORE authorize_inbound; reserve ONLY after authorization succeeds.
        if self.replay_enforcement == ReplayEnforcement::Enforced
            && self
                .replay
                .inspect(&binding.caller, binding.sequence)
                .is_err()
        {
            observe_replay_rejected(step, call_id);
            return;
        }
        if let Err(denial) = self.authorize_inbound_policy(&binding) {
            self.send_denial(from, &binding, denial, step);
            return;
        }
        if self.replay_enforcement == ReplayEnforcement::Enforced
            && self
                .replay
                .reserve(&binding.caller, binding.sequence)
                .is_err()
        {
            observe_replay_rejected(step, call_id);
            return;
        }
        self.dispatch_verified(from, binding, arguments, call_id, step);
    }

    fn emit_delivery(
        &self,
        delivery: &ActorDelivery,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        if let Some(id) = delivery.call_id
            && delivery.effect_class == EffectClass::Mutation
        {
            step.observe(ParitySimObservation::EffectApplied {
                call_id: id,
                value: delivery.value,
            });
        }
        self.send_reply(&delivery.reply_to, &delivery.binding, delivery.value, step);
    }

    fn dispatch_verified(
        &mut self,
        from: &Endpoint,
        binding: RequestBinding,
        arguments: &Value,
        call_id: Option<u32>,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let command = match (
            binding.scope.protocol.as_str(),
            binding.scope.operation.name.as_str(),
            binding.scope.operation.permission,
        ) {
            (PRIMARY_PROTOCOL, "increment", OperationPermission::Send) => {
                let by = extract_delta(arguments).expect("increment u64 arg");
                SimActorCommand::Increment(by)
            }
            (PRIMARY_PROTOCOL, "hold", OperationPermission::Send) => {
                let by = extract_delta(arguments).expect("hold u64 arg");
                match self.policy {
                    SimHostPolicy::SaturatedGatedGen1 => SimActorCommand::IncrementAndStop(by),
                    _ => SimActorCommand::Increment(by),
                }
            }
            (PRIMARY_PROTOCOL, "increment_and_stop", OperationPermission::Send) => {
                let by = extract_delta(arguments).expect("increment_and_stop u64 arg");
                SimActorCommand::IncrementAndStop(by)
            }
            (PRIMARY_PROTOCOL, "trigger_stop", OperationPermission::Stop) => {
                SimActorCommand::StopControl
            }
            (PRIMARY_PROTOCOL | SIBLING_PROTOCOL, "value", OperationPermission::Send) => {
                SimActorCommand::ReadValue
            }
            (SIBLING_PROTOCOL, "increment", OperationPermission::Send) => {
                let by = extract_delta(arguments).expect("sibling increment u64 arg");
                SimActorCommand::Increment(by)
            }
            _ => {
                step.observe(ParitySimObservation::StaleOrInvalidDropped);
                return;
            }
        };
        let slot = if binding.scope.protocol.as_str() == SIBLING_PROTOCOL {
            &mut self.sibling
        } else {
            &mut self.primary
        };
        let request = QueuedRequest {
            from: from.clone(),
            binding,
            command,
            call_id,
        };
        match slot.admit(request) {
            AdmitOutcome::Applied(delivery) => self.emit_delivery(&delivery, step),
            AdmitOutcome::Queued | AdmitOutcome::Retired => {}
            AdmitOutcome::SaturatedOverflow => {
                if let Some(id) = call_id {
                    step.observe(ParitySimObservation::MailboxSaturated { call_id: id });
                }
            }
        }
    }

    fn try_settle_outstanding(
        &mut self,
        datagram: &Datagram,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) -> bool {
        if self.outstanding.is_empty() {
            return false;
        }
        // Check authenticated denial against any outstanding binding.
        if datagram.protected() == AuthorizationDenial::Forbidden.protected_bytes() {
            let matched = self
                .outstanding
                .iter()
                .find(|(_, call)| {
                    poll_immediate(self.identity.verify(VerificationInput {
                        protected: datagram.protected(),
                        proof: datagram.proof(),
                        context: VerificationContext::Expected(ProofSubject::Denial(&call.binding)),
                    }))
                    .is_ok()
                })
                .map(|(seq, _)| *seq);
            if let Some(sequence) = matched {
                let removed = self.outstanding.remove(&sequence);
                let call_id = removed.and_then(|entry| entry.call_id);
                emit_settlement(step, sequence, call_id, CallSettlement::Denied);
                return true;
            }
            return false;
        }
        // Check verified reply against any outstanding binding.
        let matched = self.outstanding.iter().find_map(|(seq, call)| {
            if !proves_reply(&self.identity, datagram, &call.binding) {
                return None;
            }
            let value: u64 = envelope::decode_reply(datagram.protected(), &call.binding).ok()?;
            Some((*seq, value))
        });
        if let Some((sequence, value)) = matched {
            let removed = self.outstanding.remove(&sequence);
            let call_id = removed.and_then(|entry| entry.call_id);
            emit_settlement(step, sequence, call_id, CallSettlement::Completed(value));
            return true;
        }
        false
    }

    fn expire_timeouts(&mut self, now: Duration, step: &mut HostStep<'_, ParitySimObservation>) {
        self.now = now;
        while let Some(expired) = self.timers.pop_due(now) {
            step.observe(ParitySimObservation::TimerFired(expired.key));
        }
        let expired: Vec<u64> = self
            .outstanding
            .iter()
            .filter(|(_, call)| call.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for sequence in expired {
            let removed = self.outstanding.remove(&sequence);
            let call_id = removed.and_then(|entry| entry.call_id);
            emit_settlement(step, sequence, call_id, CallSettlement::Uncertain);
        }
    }
}

fn encode_call_args(method: CallMethod, call_id: Option<u32>) -> Value {
    match (method, call_id) {
        (
            CallMethod::Increment(by)
            | CallMethod::HoldAndStop(by)
            | CallMethod::IncrementAndStop(by),
            Some(id),
        ) => {
            json!({ "call_id": id, "delta": by })
        }
        (CallMethod::TriggerStop | CallMethod::Value, Some(id)) => json!({ "call_id": id }),
        (
            CallMethod::Increment(by)
            | CallMethod::HoldAndStop(by)
            | CallMethod::IncrementAndStop(by),
            None,
        ) => json!(by),
        (CallMethod::TriggerStop | CallMethod::Value, None) => json!(()),
    }
}

fn extract_call_id(arguments: &Value) -> Option<u32> {
    arguments
        .get("call_id")
        .and_then(Value::as_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn extract_delta(arguments: &Value) -> Option<u64> {
    arguments
        .as_u64()
        .or_else(|| arguments.get("delta").and_then(Value::as_u64))
}

fn emit_settlement(
    step: &mut HostStep<'_, ParitySimObservation>,
    sequence: u64,
    call_id: Option<u32>,
    settlement: CallSettlement,
) {
    step.observe(ParitySimObservation::CallSettled {
        sequence,
        settlement,
    });
    if let Some(id) = call_id {
        step.observe(ParitySimObservation::CampaignCallSettled {
            call_id: id,
            settlement,
        });
    }
}

fn observe_unverified(step: &mut HostStep<'_, ParitySimObservation>, call_id: Option<u32>) {
    if let Some(id) = call_id {
        step.observe(ParitySimObservation::UnverifiedInbound { call_id: id });
    }
    step.observe(ParitySimObservation::StaleOrInvalidDropped);
}

fn observe_replay_rejected(step: &mut HostStep<'_, ParitySimObservation>, call_id: Option<u32>) {
    if call_id.is_some() {
        step.observe(ParitySimObservation::ReplayRejected);
    }
    step.observe(ParitySimObservation::StaleOrInvalidDropped);
}

impl SimHost for ParitySimHost {
    type Config = ParitySimConfig;
    type Input = ParitySimInput;
    type Observation = ParitySimObservation;
    type StartupError = Infallible;

    fn boot(config: &Self::Config, endpoint: &Endpoint, now: Duration) -> Result<Self, Infallible> {
        let identity = SimulatedMeshIdentity::new(
            endpoint.node().clone(),
            sim_deployment(),
            sim_network(),
            SECRET,
        );
        let forged_identity = SimulatedMeshIdentity::new(
            endpoint.node().clone(),
            sim_deployment(),
            sim_network(),
            FORGED_SECRET,
        );
        let effective_policy = match config.policy {
            SimHostPolicy::SaturatedGatedGen1 if !endpoint.session().as_str().ends_with("-1") => {
                SimHostPolicy::Standard
            }
            other => other,
        };
        let (capacity, gate) = match effective_policy {
            SimHostPolicy::SaturatedGatedGen1 => (2, GateState::Held),
            SimHostPolicy::Standard
            | SimHostPolicy::DenyPrimaryIncrement
            | SimHostPolicy::StopRequiresAdmin => (8, GateState::Open),
        };
        Ok(Self {
            endpoint: endpoint.clone(),
            now,
            policy: effective_policy,
            caller_grant: CallerGrantState::Authorized,
            replay_enforcement: config.replay_enforcement,
            admin_principal: config.admin_principal.clone(),
            identity,
            forged_identity,
            sequence: RequestSequence::default(),
            replay: ReplayWindow::new(REPLAY_CAPACITY),
            timers: TimerQueue::new(),
            primary: SimActorSlot::boot(capacity, gate),
            sibling: SimActorSlot::boot(8, GateState::Open),
            outstanding: BTreeMap::new(),
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        match input {
            HostInput::Local(ParitySimInput::SendCall(spec)) => self.send_call(&spec, step),
            HostInput::Local(ParitySimInput::HoldPrimaryGate { capacity }) => {
                self.primary.hold_gate(capacity);
            }
            HostInput::Local(ParitySimInput::ReleasePrimaryGate) => {
                let replies = self.primary.release_gate();
                for delivery in &replies {
                    self.emit_delivery(delivery, step);
                }
            }
            HostInput::Local(ParitySimInput::SetCallerGrant(state)) => {
                self.caller_grant = state;
            }
            HostInput::Local(ParitySimInput::ScheduleTimer { id, at }) => {
                let _token = self
                    .timers
                    .schedule(id, at, id)
                    .expect("finite virtual timer schedule");
            }
            HostInput::Local(ParitySimInput::ReadState) => {
                let primary_lifecycle = self.primary.lifecycle();
                let primary = self.primary.value();
                let sibling = self.sibling.value();
                step.observe(ParitySimObservation::HostState {
                    primary,
                    sibling,
                    primary_lifecycle,
                    unread_on_stop: self.primary.unread_on_stop,
                    overflow_refused: self.primary.overflow_refused,
                });
            }
            HostInput::Packet { from, datagram } => {
                self.handle_inbound_packet(&from, &datagram, step);
            }
            HostInput::Tick(now) => self.expire_timeouts(now, step),
        }
    }
}

// ---------------------------------------------------------------------------
// Simulator orchestration helpers
// ---------------------------------------------------------------------------

struct SimCluster {
    sim: ClusterSimulator<ParitySimHost>,
    now: Duration,
    endpoints: BTreeMap<HostId, Endpoint>,
    settlements: Vec<(HostId, u64, CallSettlement)>,
}

impl SimCluster {
    fn boot(host_policy: SimHostPolicy) -> Self {
        let mut sim = ClusterSimulator::new(
            vec![
                ParitySimConfig {
                    policy: host_policy,
                    ..ParitySimConfig::standard()
                },
                ParitySimConfig::standard(),
                ParitySimConfig::standard(),
            ],
            PACKET_LIMIT,
        )
        .expect("simulator boots");
        let admin_ep = start_host(&mut sim, ADMIN_ID);
        let caller_ep = start_host(&mut sim, CALLER_ID);
        // Re-create with admin_principal wired into HOST_ID if StopRequiresAdmin.
        if matches!(host_policy, SimHostPolicy::StopRequiresAdmin) {
            let admin_principal = PrincipalAid::from(admin_ep.node().clone());
            let mut wired = ClusterSimulator::new(
                vec![
                    ParitySimConfig {
                        policy: host_policy,
                        admin_principal: Some(admin_principal),
                        replay_enforcement: ReplayEnforcement::Enforced,
                    },
                    ParitySimConfig::standard(),
                    ParitySimConfig::standard(),
                ],
                PACKET_LIMIT,
            )
            .expect("simulator boots");
            let host_ep = start_host(&mut wired, HOST_ID);
            let caller_ep = start_host(&mut wired, CALLER_ID);
            let admin_ep = start_host(&mut wired, ADMIN_ID);
            let mut endpoints = BTreeMap::new();
            endpoints.insert(HOST_ID, host_ep);
            endpoints.insert(CALLER_ID, caller_ep);
            endpoints.insert(ADMIN_ID, admin_ep);
            return Self {
                sim: wired,
                now: Duration::ZERO,
                endpoints,
                settlements: Vec::new(),
            };
        }
        let host_ep = start_host(&mut sim, HOST_ID);
        let mut endpoints = BTreeMap::new();
        endpoints.insert(HOST_ID, host_ep);
        endpoints.insert(CALLER_ID, caller_ep);
        endpoints.insert(ADMIN_ID, admin_ep);
        Self {
            sim,
            now: Duration::ZERO,
            endpoints,
            settlements: Vec::new(),
        }
    }

    fn endpoint(&self, host: HostId) -> Endpoint {
        self.endpoints
            .get(&host)
            .expect("host endpoint started")
            .clone()
    }

    fn record_events(&mut self, events: &[ScenarioEvent<ParitySimObservation>]) {
        for event in events {
            if let ScenarioEvent::Observed {
                host,
                observation:
                    ParitySimObservation::CallSettled {
                        sequence,
                        settlement,
                    },
                ..
            } = event
            {
                self.settlements.push((*host, *sequence, *settlement));
            }
        }
    }

    fn send_call(&mut self, from: HostId, spec: OutboundCallSpec) -> Vec<PacketId> {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: from,
                input: ParitySimInput::SendCall(spec),
            })
            .expect("send call succeeds");
        self.record_events(&events);
        events
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Enqueued { packet, .. } => Some(packet),
                _ => None,
            })
            .collect()
    }

    fn deliver_all(&mut self) -> Vec<ScenarioEvent<ParitySimObservation>> {
        let mut all = Vec::new();
        loop {
            let pending: Vec<PacketId> = self.sim.pending().collect();
            if pending.is_empty() {
                break;
            }
            for id in pending {
                let events = self
                    .sim
                    .advance(ScenarioInput::Packet {
                        id,
                        action: PacketAction::Deliver,
                    })
                    .expect("packet deliver succeeds");
                self.record_events(&events);
                all.extend(events);
            }
        }
        all
    }

    fn advance_past_deadline(&mut self) {
        self.now += CALL_DEADLINE + Duration::from_secs(1);
        let events = self
            .sim
            .advance(ScenarioInput::AdvanceMonotonic(self.now))
            .expect("monotonic clock advances");
        self.record_events(&events);
    }

    fn call_and_settle(&mut self, from: HostId, spec: OutboundCallSpec) -> CallSettlement {
        let before = self.settlements.len();
        let _packets = self.send_call(from, spec);
        let _events = self.deliver_all();
        if self.settlements.len() == before {
            self.advance_past_deadline();
        }
        assert_eq!(
            self.settlements.len(),
            before + 1,
            "single call must produce exactly one settlement"
        );
        self.settlements[before].2
    }

    fn restart_host(&mut self) -> (RuntimeSessionId, RuntimeSessionId) {
        let old_ep = self.endpoint(HOST_ID);
        let _crashed = self
            .sim
            .advance(ScenarioInput::Crash(HOST_ID))
            .expect("host crashes");
        let new_ep = start_host(&mut self.sim, HOST_ID);
        assert_eq!(old_ep.node(), new_ep.node());
        assert_ne!(old_ep.session(), new_ep.session());
        self.endpoints.insert(HOST_ID, new_ep.clone());
        (old_ep.session().clone(), new_ep.session().clone())
    }

    fn read_host_state(&mut self) -> ObservedHostState {
        let events = self
            .sim
            .advance(ScenarioInput::Local {
                host: HOST_ID,
                input: ParitySimInput::ReadState,
            })
            .expect("read host state");
        for event in events {
            if let ScenarioEvent::Observed {
                observation:
                    ParitySimObservation::HostState {
                        primary,
                        sibling,
                        primary_lifecycle,
                        unread_on_stop,
                        overflow_refused,
                    },
                ..
            } = event
            {
                return ObservedHostState {
                    primary,
                    sibling,
                    primary_lifecycle,
                    unread_on_stop,
                    overflow_refused,
                };
            }
        }
        panic!("host must emit HostState observation")
    }
}

pub(super) fn start_host<Host: SimHost>(sim: &mut ClusterSimulator<Host>, host: HostId) -> Endpoint
where
    Host::StartupError: Debug,
{
    let events = sim
        .advance(ScenarioInput::Start(host))
        .expect("host starts");
    for event in events {
        if let ScenarioEvent::Started { endpoint, .. } = event {
            return endpoint;
        }
    }
    panic!("Start must emit Started event")
}

// ---------------------------------------------------------------------------
// Seven declarative ParityCase executions over ClusterSimulator
// ---------------------------------------------------------------------------

fn run_authorized_round_trip() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(3),
        ),
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(4),
        ),
    );
    let s3 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(host, CallTargetActor::Sibling, CallMethod::Increment(2)),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthorizedRoundTrip,
        settlements: vec![s1, s2, s3],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_authenticated_denial() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::DenyPrimaryIncrement);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(10),
        ),
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(host, CallTargetActor::Sibling, CallMethod::Increment(5)),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthenticatedDenialPreservesState,
        settlements: vec![s1, s2],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_forged_proof() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            authenticity: ProofAuthenticity::Forged,
            ..OutboundCallSpec::authentic(
                host.clone(),
                CallTargetActor::Primary,
                CallMethod::Increment(9),
            )
        },
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(host, CallTargetActor::Primary, CallMethod::Increment(1)),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::ForgedProofYieldsUncertainAndNoMutation,
        settlements: vec![s1, s2],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_volatile_restart() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let gen1_host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            gen1_host,
            CallTargetActor::Primary,
            CallMethod::Increment(4),
        ),
    );
    let (gen1_rt, gen2_rt) = cluster.restart_host();
    assert_ne!(gen1_rt, gen2_rt);
    let gen2_host = cluster.endpoint(HOST_ID);
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            binding_runtime_override: Some(gen1_rt),
            ..OutboundCallSpec::authentic(
                gen2_host.clone(),
                CallTargetActor::Primary,
                CallMethod::Increment(99),
            )
        },
    );
    let s3 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            gen2_host,
            CallTargetActor::Primary,
            CallMethod::Increment(2),
        ),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic,
        settlements: vec![s1, s2, s3],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_authorized_stop() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::StopRequiresAdmin);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(3),
        ),
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::TriggerStop,
        ),
    );
    let after_denied = cluster.read_host_state();
    assert_eq!(
        after_denied.primary_lifecycle,
        ActorLifecycle::Active,
        "denied Stop must leave primary actor active"
    );
    let s3 = cluster.call_and_settle(
        ADMIN_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::TriggerStop,
        ),
    );
    let after_authorized = cluster.read_host_state();
    assert_eq!(
        after_authorized.primary_lifecycle,
        ActorLifecycle::Retired,
        "authorized Stop must retire primary actor"
    );
    let s4 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(host, CallTargetActor::Sibling, CallMethod::Increment(5)),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress,
        settlements: vec![s1, s2, s3, s4],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_lost_link() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(2),
        ),
    );
    let _link = cluster
        .sim
        .advance(ScenarioInput::SetLink {
            from: HOST_ID,
            to: CALLER_ID,
            state: LinkState::Partitioned,
        })
        .expect("partition return link");
    let before = cluster.settlements.len();
    let req_packets = cluster.send_call(
        CALLER_ID,
        OutboundCallSpec::authentic(
            host.clone(),
            CallTargetActor::Primary,
            CallMethod::Increment(5),
        ),
    );
    assert_eq!(req_packets.len(), 1);
    let drop_events = cluster.deliver_all();
    assert!(
        drop_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Dropped {
                reason: DropReason::Partitioned,
                ..
            }
        )),
        "partitioned return link must drop the reply packet"
    );
    cluster.advance_past_deadline();
    let s2 = cluster.settlements[before].2;

    let _link = cluster
        .sim
        .advance(ScenarioInput::SetLink {
            from: HOST_ID,
            to: CALLER_ID,
            state: LinkState::Connected,
        })
        .expect("restore return link");
    let s3 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec::authentic(host, CallTargetActor::Sibling, CallMethod::Increment(1)),
    );
    let state = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::LostLinkYieldsUncertainAndPreservesCustody,
        settlements: vec![s1, s2, s3],
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

struct SaturatedGen1Artifacts {
    settlements: Vec<CallSettlement>,
    delayed_gen1_request: PacketId,
    stale_gen1_reply: PacketId,
    delayed_until: Duration,
}

fn duplicate_and_delay(cluster: &mut SimCluster, packet: PacketId, until: Duration) -> PacketId {
    let dup_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: packet,
            action: PacketAction::Duplicate,
        })
        .expect("duplicate packet");
    let copy = dup_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Duplicated { copy, .. } => Some(*copy),
            _ => None,
        })
        .expect("duplicated packet id");
    let _delayed = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: copy,
            action: PacketAction::Delay { until },
        })
        .expect("delay duplicated packet");
    copy
}

fn run_saturated_gen1_phase(cluster: &mut SimCluster) -> SaturatedGen1Artifacts {
    let gen1_host = cluster.endpoint(HOST_ID);
    let delayed_until = CALL_DEADLINE * 3;
    // Schedule a volatile gen-1 timer due after gen-2 restart to verify crash discards it.
    let _timer = cluster
        .sim
        .advance(ScenarioInput::Local {
            host: HOST_ID,
            input: ParitySimInput::ScheduleTimer {
                id: 1,
                at: delayed_until,
            },
        })
        .expect("schedule gen-1 volatile timer");

    let mut req_packets = Vec::new();
    for _ in 0..4 {
        let sent = cluster.send_call(
            CALLER_ID,
            OutboundCallSpec::authentic(
                gen1_host.clone(),
                CallTargetActor::Primary,
                CallMethod::HoldAndStop(1),
            ),
        );
        req_packets.extend(sent);
    }
    assert_eq!(req_packets.len(), 4);
    let delayed_gen1_request = duplicate_and_delay(cluster, req_packets[0], delayed_until);

    for id in req_packets {
        let events = cluster
            .sim
            .advance(ScenarioInput::Packet {
                id,
                action: PacketAction::Deliver,
            })
            .expect("deliver gen-1 call");
        cluster.record_events(&events);
    }
    let release_events = cluster
        .sim
        .advance(ScenarioInput::Local {
            host: HOST_ID,
            input: ParitySimInput::ReleasePrimaryGate,
        })
        .expect("release gen-1 gate");
    cluster.record_events(&release_events);
    let gen1_reply_packet = release_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("Call #1 reply enqueued");
    let stale_gen1_reply = duplicate_and_delay(cluster, gen1_reply_packet, delayed_until);

    let deliver_reply = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: gen1_reply_packet,
            action: PacketAction::Deliver,
        })
        .expect("deliver Call #1 reply");
    cluster.record_events(&deliver_reply);
    let gen1_state = cluster.read_host_state();
    assert_eq!(gen1_state.primary, 1);
    assert_eq!(gen1_state.primary_lifecycle, ActorLifecycle::Retired);
    assert_eq!(gen1_state.unread_on_stop, 2);
    assert_eq!(gen1_state.overflow_refused, 1);
    cluster.advance_past_deadline();

    let mut settlements: Vec<CallSettlement> = cluster
        .settlements
        .iter()
        .map(|(_, _, settlement)| *settlement)
        .collect();
    assert_eq!(settlements.len(), 4);
    settlements.sort();
    SaturatedGen1Artifacts {
        settlements,
        delayed_gen1_request,
        stale_gen1_reply,
        delayed_until,
    }
}

fn verify_gen2_live_call_rejects_stale_reply(
    cluster: &mut SimCluster,
    gen2_host: Endpoint,
    stale_gen1_reply: PacketId,
) -> CallSettlement {
    let settled_before = cluster.settlements.len();
    let gen2_req_packets = cluster.send_call(
        CALLER_ID,
        OutboundCallSpec::authentic(gen2_host, CallTargetActor::Primary, CallMethod::Value),
    );
    assert_eq!(gen2_req_packets.len(), 1);
    let host_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: gen2_req_packets[0],
            action: PacketAction::Deliver,
        })
        .expect("deliver gen-2 Value request");
    let gen2_reply_packet = host_events
        .iter()
        .find_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("gen-2 Value reply enqueued");

    // Deliver stale gen-1 reply WHILE CALLER_ID.outstanding holds the active gen-2 binding.
    let stale_reply_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale_gen1_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver stale gen-1 reply against active gen-2 call");
    cluster.record_events(&stale_reply_events);
    assert_eq!(
        cluster.settlements.len(),
        settled_before,
        "stale gen-1 reply must be rejected by active gen-2 correlation/verification"
    );
    assert!(
        stale_reply_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Observed {
                observation: ParitySimObservation::StaleOrInvalidDropped,
                ..
            }
        )),
        "rejected stale gen-1 reply must be explicitly dropped as StaleOrInvalidDropped"
    );

    let deliver_gen2_reply = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: gen2_reply_packet,
            action: PacketAction::Deliver,
        })
        .expect("deliver genuine gen-2 Value reply");
    cluster.record_events(&deliver_gen2_reply);
    assert_eq!(cluster.settlements.len(), settled_before + 1);
    cluster.settlements[settled_before].2
}

fn run_saturated_shutdown() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::SaturatedGatedGen1);
    let mut gen1 = run_saturated_gen1_phase(&mut cluster);

    let (gen1_rt, gen2_rt) = cluster.restart_host();
    assert_ne!(gen1_rt, gen2_rt);
    let gen2_host = cluster.endpoint(HOST_ID);

    cluster.now = gen1.delayed_until;
    let tick_events = cluster
        .sim
        .advance(ScenarioInput::AdvanceMonotonic(cluster.now))
        .expect("advance to stale delivery time");
    assert!(
        !tick_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Observed {
                observation: ParitySimObservation::TimerFired(_),
                ..
            }
        )),
        "volatile gen-1 host timer must not fire on gen-2 after crash/restart"
    );
    cluster.record_events(&tick_events);

    let stale_req_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: gen1.delayed_gen1_request,
            action: PacketAction::Deliver,
        })
        .expect("deliver stale gen-1 request");
    assert!(
        stale_req_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Dropped {
                reason: DropReason::StaleDestination,
                ..
            }
        )),
        "stale gen-1 endpoint packet must be dropped as StaleDestination"
    );

    let stale_before = cluster.settlements.len();
    let stale_call_packets = cluster.send_call(
        CALLER_ID,
        OutboundCallSpec {
            binding_runtime_override: Some(gen1_rt),
            ..OutboundCallSpec::authentic(
                gen2_host.clone(),
                CallTargetActor::Primary,
                CallMethod::HoldAndStop(50),
            )
        },
    );
    assert_eq!(stale_call_packets.len(), 1);
    let stale_call_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: stale_call_packets[0],
            action: PacketAction::Deliver,
        })
        .expect("deliver stale gen-1 runtime call to gen-2");
    assert!(
        stale_call_events.iter().any(|event| matches!(
            event,
            ScenarioEvent::Observed {
                observation: ParitySimObservation::StaleOrInvalidDropped,
                ..
            }
        )),
        "gen-2 must fence call bound to gen-1 runtime"
    );
    cluster.advance_past_deadline();
    assert_eq!(cluster.settlements.len(), stale_before + 1);
    let stale_settlement = cluster.settlements[stale_before].2;

    let fresh_value =
        verify_gen2_live_call_rejects_stale_reply(&mut cluster, gen2_host, gen1.stale_gen1_reply);
    let state = cluster.read_host_state();
    gen1.settlements.push(stale_settlement);
    gen1.settlements.push(fresh_value);
    ParityTranscript {
        case: ParityCase::SaturatedShutdownAndStaleReplayIsolation,
        settlements: gen1.settlements,
        host_counter_after: state.primary,
        sibling_counter_after: state.sibling,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::DeterministicSim,
    }
}
