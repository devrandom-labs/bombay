//! Deterministic `ClusterSimulator` backend for the shared `SIM-09` parity suite.
//!
//! Runs real [`ClusterSimulator`], [`TransportPort`], [`ReplayWindow`],
//! [`RequestSequence`], [`SimulatedMeshIdentity`], wire `envelope` encode/decode,
//! and synchronous direct [`bombay_engine::Driver`] actors with zero Tokio runtime.

use core::cell::RefCell;
use core::convert::Infallible;
use core::future::{Future, poll_fn};
use core::num::NonZeroUsize;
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

use crate::domain::auth::{ReplayWindow, RequestSequence};
use crate::ports::identity::{
    ActorHost, ActorName, AuthorizationDenial, CallerSession, DeploymentId, EvidenceClaims,
    Operation, OperationName, OperationPermission, PrincipalAid, ProofBinding, ProofPurpose,
    ProtectionInput, ProtocolName, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId,
    TenantId, VerificationContext, VerificationInput,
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

const SECRET: u64 = 0x5eed;
const FORGED_SECRET: u64 = SECRET ^ 1;
const PACKET_LIMIT: NonZeroUsize = NonZeroUsize::new(64).expect("positive packet limit");
const REPLAY_CAPACITY: NonZeroUsize = NonZeroUsize::new(16).expect("positive replay capacity");
const CALL_DEADLINE: Duration = Duration::from_secs(5);

const PRIMARY_PROTOCOL: &str = "Counter";
const SIBLING_PROTOCOL: &str = "SiblingCounter";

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

fn poll_immediate<Output>(future: impl Future<Output = Output>) -> Output {
    let mut pinned = pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    match pinned.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("simulated identity operation must settle synchronously"),
    }
}

fn sim_deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("remote-parity")).expect("valid deployment")
}

fn sim_network() -> Network {
    Network::peer(None, None, CredentialSource::Base64(Box::from("")))
}

fn protocol_name(name: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(name)).expect("valid protocol")
}

fn actor_name(name: &str) -> ActorName {
    ActorName::try_from(Box::<str>::from(name)).expect("valid actor")
}

fn operation_name(name: &str) -> OperationName {
    OperationName::try_from(Box::<str>::from(name)).expect("valid operation")
}

// ---------------------------------------------------------------------------
// Synchronous direct bombay_engine::Driver actor
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum SimActorCommand {
    Increment(u64),
    IncrementAndStop(u64),
    StopControl,
    ReadValue,
}

struct SimCounterBehavior {
    value: u64,
    last_reply: Rc<RefCell<Option<u64>>>,
}

impl Behavior for SimCounterBehavior {
    type Protocol = MessageProtocol<MailAddr, SimActorCommand>;
    type Event = User<MailAddr, SimActorCommand>;
    type Sends = Vec<Never>;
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
                *self.last_reply.borrow_mut() = Some(self.value);
                Ok(Actions::cont())
            }
            SimActorCommand::IncrementAndStop(by) => {
                self.value = self.value.saturating_add(by);
                *self.last_reply.borrow_mut() = Some(self.value);
                Ok(Actions::stop())
            }
            SimActorCommand::StopControl => {
                *self.last_reply.borrow_mut() = Some(self.value);
                Ok(Actions::stop())
            }
            SimActorCommand::ReadValue => {
                *self.last_reply.borrow_mut() = Some(self.value);
                Ok(Actions::cont())
            }
        }
    }
}

struct SimCounterEnv {
    inbox: Rc<RefCell<Option<SimActorCommand>>>,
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
            assert_eq!(actions.sends, [] as [Never; 0]);
            assert!(actions.creates.is_empty());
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
        assert_eq!(actions.sends, [] as [Never; 0]);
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
enum GateState {
    Open,
    Held,
}

struct QueuedRequest {
    from: Endpoint,
    binding: RequestBinding,
    command: SimActorCommand,
}

struct SimActorSlot {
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
    fn boot(mailbox_capacity: usize, gate: GateState) -> Self {
        let inbox = Rc::new(RefCell::new(None));
        let last_reply = Rc::new(RefCell::new(None));
        let behavior = SimCounterBehavior {
            value: 0,
            last_reply: Rc::clone(&last_reply),
        };
        let env = SimCounterEnv {
            inbox: Rc::clone(&inbox),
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

    fn admit(&mut self, request: QueuedRequest) -> Option<(Endpoint, RequestBinding, u64)> {
        if self.driver.is_none() {
            self.overflow_refused = self.overflow_refused.saturating_add(1);
            return None;
        }
        match self.gate {
            GateState::Open => {
                let value = self.execute_one(request.command)?;
                Some((request.from, request.binding, value))
            }
            GateState::Held => {
                if self.held_active.is_none() {
                    self.held_active = Some(request);
                } else if self.queued.len() < self.mailbox_capacity {
                    self.queued.push_back(request);
                } else {
                    self.overflow_refused = self.overflow_refused.saturating_add(1);
                }
                None
            }
        }
    }

    fn release_gate(&mut self) -> Vec<(Endpoint, RequestBinding, u64)> {
        self.gate = GateState::Open;
        let mut replies = Vec::new();
        if let Some(active) = self.held_active.take()
            && let Some(value) = self.execute_one(active.command)
        {
            replies.push((active.from, active.binding, value));
        }
        while self.driver.is_some() {
            let Some(next_req) = self.queued.pop_front() else {
                break;
            };
            if let Some(value) = self.execute_one(next_req.command) {
                replies.push((next_req.from, next_req.binding, value));
            }
        }
        replies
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
enum SimHostPolicy {
    Standard,
    DenyPrimaryIncrement,
    StopRequiresAdmin,
    SaturatedGatedGen1,
}

#[derive(Clone, Debug)]
struct ParitySimConfig {
    policy: SimHostPolicy,
    admin_principal: Option<PrincipalAid>,
}

#[derive(Clone, Copy, Debug)]
enum ProofAuthenticity {
    Authentic,
    Forged,
}

#[derive(Clone, Copy, Debug)]
enum CallTargetActor {
    Primary,
    Sibling,
}

#[derive(Clone, Copy, Debug)]
enum CallMethod {
    Increment(u64),
    HoldAndStop(u64),
    TriggerStop,
    Value,
}

#[derive(Clone, Debug)]
struct OutboundCallSpec {
    target: Endpoint,
    actor: CallTargetActor,
    method: CallMethod,
    authenticity: ProofAuthenticity,
    binding_runtime_override: Option<RuntimeSessionId>,
}

#[derive(Debug)]
enum ParitySimInput {
    SendCall(OutboundCallSpec),
    ReleasePrimaryGate,
    ReadState,
}

#[derive(Debug, Eq, PartialEq)]
enum ParitySimObservation {
    CallSettled {
        sequence: u64,
        settlement: CallSettlement,
    },
    HostState {
        primary: u64,
        sibling: u64,
        unread_on_stop: usize,
        overflow_refused: usize,
    },
    StaleOrInvalidDropped,
}

struct OutstandingCall {
    binding: RequestBinding,
    deadline: Duration,
}

struct ParitySimHost {
    endpoint: Endpoint,
    now: Duration,
    policy: SimHostPolicy,
    admin_principal: Option<PrincipalAid>,
    identity: SimulatedMeshIdentity,
    forged_identity: SimulatedMeshIdentity,
    sequence: RequestSequence,
    replay: ReplayWindow,
    primary: SimActorSlot,
    sibling: SimActorSlot,
    outstanding: BTreeMap<u64, OutstandingCall>,
}

impl ParitySimHost {
    fn authorize_inbound_policy(
        &self,
        binding: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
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
        let (proto, actor, op_name, permission) = match (spec.actor, spec.method) {
            (CallTargetActor::Primary, CallMethod::Increment(_)) => (
                PRIMARY_PROTOCOL,
                PRIMARY_PROTOCOL,
                "increment",
                OperationPermission::Send,
            ),
            (CallTargetActor::Primary, CallMethod::HoldAndStop(_)) => (
                PRIMARY_PROTOCOL,
                PRIMARY_PROTOCOL,
                "hold",
                OperationPermission::Send,
            ),
            (CallTargetActor::Primary, CallMethod::TriggerStop) => (
                PRIMARY_PROTOCOL,
                PRIMARY_PROTOCOL,
                "trigger_stop",
                OperationPermission::Stop,
            ),
            (CallTargetActor::Primary, CallMethod::Value) => (
                PRIMARY_PROTOCOL,
                PRIMARY_PROTOCOL,
                "value",
                OperationPermission::Send,
            ),
            (CallTargetActor::Sibling, CallMethod::Increment(_)) => (
                SIBLING_PROTOCOL,
                SIBLING_PROTOCOL,
                "increment",
                OperationPermission::Send,
            ),
            (CallTargetActor::Sibling, CallMethod::Value) => (
                SIBLING_PROTOCOL,
                SIBLING_PROTOCOL,
                "value",
                OperationPermission::Send,
            ),
            (CallTargetActor::Sibling, CallMethod::HoldAndStop(_) | CallMethod::TriggerStop) => {
                panic!("sibling only supports increment and value")
            }
        };
        let target_runtime = spec
            .binding_runtime_override
            .clone()
            .unwrap_or_else(|| spec.target.session().clone());
        RequestBinding {
            caller: CallerSession {
                principal: PrincipalAid::from(self.endpoint.node().clone()),
                runtime: self.endpoint.session().clone(),
            },
            deployment: sim_deployment(),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(spec.target.node().clone()),
                    name: actor_name(actor),
                },
                protocol: protocol_name(proto),
                operation: Operation {
                    name: operation_name(op_name),
                    permission,
                },
            },
            target: ActorHost {
                node: spec.target.node().clone(),
                runtime: target_runtime,
                generation: 0,
            },
            sequence,
            grant_issuer: PrincipalAid::from(spec.target.node().clone()),
            authority_revision: 0,
            forwarding: None,
        }
    }

    fn send_call(
        &mut self,
        spec: &OutboundCallSpec,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let binding = self.build_binding(spec);
        let args = match spec.method {
            CallMethod::Increment(by) | CallMethod::HoldAndStop(by) => json!(by),
            CallMethod::TriggerStop | CallMethod::Value => json!(()),
        };
        let protected = envelope::encode_request(&binding, &args).expect("encode request");
        let signer = match spec.authenticity {
            ProofAuthenticity::Authentic => &self.identity,
            ProofAuthenticity::Forged => &self.forged_identity,
        };
        let proof = poll_immediate(signer.protect(ProtectionInput {
            protected: &protected,
            binding: ProofBinding {
                purpose: ProofPurpose::Request,
                request: &binding,
            },
        }))
        .expect("protect request");
        let datagram = Datagram::new(Arc::from(protected), Arc::from(proof));
        match step.try_send(&spec.target, datagram) {
            Handoff::Enqueued | Handoff::Uncertain { .. } => {
                self.outstanding.insert(
                    binding.sequence,
                    OutstandingCall {
                        binding,
                        deadline: self.now + CALL_DEADLINE,
                    },
                );
            }
            Handoff::Refused { .. } => {
                step.observe(ParitySimObservation::CallSettled {
                    sequence: binding.sequence,
                    settlement: CallSettlement::RefusedPreSend,
                });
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
        let proof = poll_immediate(self.identity.protect(ProtectionInput {
            protected: &protected,
            binding: ProofBinding {
                purpose: ProofPurpose::Reply,
                request: binding,
            },
        }))
        .expect("protect reply");
        let _handoff = step.try_send(to, Datagram::new(Arc::from(protected), Arc::from(proof)));
    }

    fn send_denial(
        &self,
        to: &Endpoint,
        binding: &RequestBinding,
        denial: AuthorizationDenial,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let protected = denial.protected_bytes();
        let proof = poll_immediate(self.identity.protect(ProtectionInput {
            protected,
            binding: ProofBinding {
                purpose: ProofPurpose::Denial,
                request: binding,
            },
        }))
        .expect("protect denial");
        let _handoff = step.try_send(to, Datagram::new(Arc::from(protected), Arc::from(proof)));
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
        if binding.deployment != sim_deployment()
            || binding.target.node != *self.endpoint.node()
            || binding.target.runtime != *self.endpoint.session()
            || binding.target.generation != 0
        {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        }
        let deployment = sim_deployment();
        let verified: Result<Arc<EvidenceClaims>, _> =
            poll_immediate(self.identity.verify(VerificationInput {
                protected: datagram.protected(),
                proof: datagram.proof(),
                context: VerificationContext::InboundRequest {
                    deployment: &deployment,
                },
            }));
        let Ok(claims) = verified else {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        };
        if claims.binding != binding {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        }
        // Check replay window BEFORE authorize_inbound; reserve ONLY after authorization succeeds.
        if self
            .replay
            .inspect(&binding.caller, binding.sequence)
            .is_err()
        {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        }
        if let Err(denial) = self.authorize_inbound_policy(&binding) {
            self.send_denial(from, &binding, denial, step);
            return;
        }
        if self
            .replay
            .reserve(&binding.caller, binding.sequence)
            .is_err()
        {
            step.observe(ParitySimObservation::StaleOrInvalidDropped);
            return;
        }
        self.dispatch_verified(from, binding, &decoded.arguments, step);
    }

    fn dispatch_verified(
        &mut self,
        from: &Endpoint,
        binding: RequestBinding,
        arguments: &Value,
        step: &mut HostStep<'_, ParitySimObservation>,
    ) {
        let command = match (
            binding.scope.protocol.as_str(),
            binding.scope.operation.name.as_str(),
            binding.scope.operation.permission,
        ) {
            (PRIMARY_PROTOCOL, "increment", OperationPermission::Send) => {
                let by = arguments.as_u64().expect("increment u64 arg");
                SimActorCommand::Increment(by)
            }
            (PRIMARY_PROTOCOL, "hold", OperationPermission::Send) => {
                let by = arguments.as_u64().expect("hold u64 arg");
                match self.policy {
                    SimHostPolicy::SaturatedGatedGen1 => SimActorCommand::IncrementAndStop(by),
                    _ => SimActorCommand::Increment(by),
                }
            }
            (PRIMARY_PROTOCOL, "trigger_stop", OperationPermission::Stop) => {
                SimActorCommand::StopControl
            }
            (PRIMARY_PROTOCOL | SIBLING_PROTOCOL, "value", OperationPermission::Send) => {
                SimActorCommand::ReadValue
            }
            (SIBLING_PROTOCOL, "increment", OperationPermission::Send) => {
                let by = arguments.as_u64().expect("sibling increment u64 arg");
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
        };
        if let Some((reply_to, reply_binding, value)) = slot.admit(request) {
            self.send_reply(&reply_to, &reply_binding, value, step);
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
                        context: VerificationContext::Expected(ProofBinding {
                            purpose: ProofPurpose::Denial,
                            request: &call.binding,
                        }),
                    }))
                    .is_ok()
                })
                .map(|(seq, _)| *seq);
            if let Some(sequence) = matched {
                self.outstanding.remove(&sequence);
                step.observe(ParitySimObservation::CallSettled {
                    sequence,
                    settlement: CallSettlement::Denied,
                });
                return true;
            }
            return false;
        }
        // Check verified reply against any outstanding binding.
        let matched = self.outstanding.iter().find_map(|(seq, call)| {
            let verified = poll_immediate(self.identity.verify(VerificationInput {
                protected: datagram.protected(),
                proof: datagram.proof(),
                context: VerificationContext::Expected(ProofBinding {
                    purpose: ProofPurpose::Reply,
                    request: &call.binding,
                }),
            }))
            .ok()?;
            if verified.binding != call.binding {
                return None;
            }
            let value: u64 = envelope::decode_reply(datagram.protected(), &call.binding).ok()?;
            Some((*seq, value))
        });
        if let Some((sequence, value)) = matched {
            self.outstanding.remove(&sequence);
            step.observe(ParitySimObservation::CallSettled {
                sequence,
                settlement: CallSettlement::Completed(value),
            });
            return true;
        }
        false
    }

    fn expire_timeouts(&mut self, now: Duration, step: &mut HostStep<'_, ParitySimObservation>) {
        self.now = now;
        let expired: Vec<u64> = self
            .outstanding
            .iter()
            .filter(|(_, call)| call.deadline <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for sequence in expired {
            self.outstanding.remove(&sequence);
            step.observe(ParitySimObservation::CallSettled {
                sequence,
                settlement: CallSettlement::Uncertain,
            });
        }
    }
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
            admin_principal: config.admin_principal.clone(),
            identity,
            forged_identity,
            sequence: RequestSequence::default(),
            replay: ReplayWindow::new(REPLAY_CAPACITY),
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
            HostInput::Local(ParitySimInput::ReleasePrimaryGate) => {
                let replies = self.primary.release_gate();
                for (to, binding, value) in replies {
                    self.send_reply(&to, &binding, value, step);
                }
            }
            HostInput::Local(ParitySimInput::ReadState) => {
                let primary = self.primary.value();
                let sibling = self.sibling.value();
                step.observe(ParitySimObservation::HostState {
                    primary,
                    sibling,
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
                    admin_principal: None,
                },
                ParitySimConfig {
                    policy: SimHostPolicy::Standard,
                    admin_principal: None,
                },
                ParitySimConfig {
                    policy: SimHostPolicy::Standard,
                    admin_principal: None,
                },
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
                    },
                    ParitySimConfig {
                        policy: SimHostPolicy::Standard,
                        admin_principal: None,
                    },
                    ParitySimConfig {
                        policy: SimHostPolicy::Standard,
                        admin_principal: None,
                    },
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

    fn read_host_state(&mut self) -> (u64, u64, usize, usize) {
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
                        unread_on_stop,
                        overflow_refused,
                    },
                ..
            } = event
            {
                return (primary, sibling, unread_on_stop, overflow_refused);
            }
        }
        panic!("host must emit HostState observation")
    }
}

fn start_host(sim: &mut ClusterSimulator<ParitySimHost>, host: HostId) -> Endpoint {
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
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(3),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(4),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s3 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host,
            actor: CallTargetActor::Sibling,
            method: CallMethod::Increment(2),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthorizedRoundTrip,
        settlements: vec![s1, s2, s3],
        host_counter_after: primary,
        sibling_counter_after: sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_authenticated_denial() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::DenyPrimaryIncrement);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(10),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host,
            actor: CallTargetActor::Sibling,
            method: CallMethod::Increment(5),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthenticatedDenialPreservesState,
        settlements: vec![s1, s2],
        host_counter_after: primary,
        sibling_counter_after: sibling,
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
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(9),
            authenticity: ProofAuthenticity::Forged,
            binding_runtime_override: None,
        },
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host,
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(1),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::ForgedProofYieldsUncertainAndNoMutation,
        settlements: vec![s1, s2],
        host_counter_after: primary,
        sibling_counter_after: sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_volatile_restart() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let gen1_host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: gen1_host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(4),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (gen1_rt, gen2_rt) = cluster.restart_host();
    assert_ne!(gen1_rt, gen2_rt);
    let gen2_host = cluster.endpoint(HOST_ID);
    // Stale traffic carrying gen-1 target runtime delivered to gen-2 must be fenced.
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: gen2_host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(99),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: Some(gen1_rt),
        },
    );
    let s3 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: gen2_host,
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(2),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::VolatileRestartAdvancesRuntimeAndFencesStaleTraffic,
        settlements: vec![s1, s2, s3],
        host_counter_after: primary,
        sibling_counter_after: sibling,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_authorized_stop() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::StopRequiresAdmin);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(3),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s2 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::TriggerStop,
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s3 = cluster.call_and_settle(
        ADMIN_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::TriggerStop,
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let s4 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host,
            actor: CallTargetActor::Sibling,
            method: CallMethod::Increment(5),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::AuthorizedStopAndDeniedStopWithSiblingProgress,
        settlements: vec![s1, s2, s3, s4],
        host_counter_after: primary,
        sibling_counter_after: sibling,
        runtime_transition: RuntimeEpochTransition::Stable,
        isolation: IsolationDomain::DeterministicSim,
    }
}

fn run_lost_link() -> ParityTranscript {
    let mut cluster = SimCluster::boot(SimHostPolicy::Standard);
    let host = cluster.endpoint(HOST_ID);
    let s1 = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(2),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    // Partition return link Host -> Caller after Host takes custody of increment(5).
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
        OutboundCallSpec {
            target: host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::Increment(5),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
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

    // Restore link and confirm custody preserved without auto-resend.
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
        OutboundCallSpec {
            target: host,
            actor: CallTargetActor::Sibling,
            method: CallMethod::Increment(1),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    ParityTranscript {
        case: ParityCase::LostLinkYieldsUncertainAndPreservesCustody,
        settlements: vec![s1, s2, s3],
        host_counter_after: primary,
        sibling_counter_after: sibling,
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
    let mut req_packets = Vec::new();
    for _ in 0..4 {
        let sent = cluster.send_call(
            CALLER_ID,
            OutboundCallSpec {
                target: gen1_host.clone(),
                actor: CallTargetActor::Primary,
                method: CallMethod::HoldAndStop(1),
                authenticity: ProofAuthenticity::Authentic,
                binding_runtime_override: None,
            },
        );
        req_packets.extend(sent);
    }
    assert_eq!(req_packets.len(), 4);
    let delayed_until = CALL_DEADLINE * 3;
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
    let (gen1_primary, _, unread_on_stop, overflow_refused) = cluster.read_host_state();
    assert_eq!(gen1_primary, 1);
    assert_eq!(unread_on_stop, 2);
    assert_eq!(overflow_refused, 1);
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
    let stale_reply_events = cluster
        .sim
        .advance(ScenarioInput::Packet {
            id: gen1.stale_gen1_reply,
            action: PacketAction::Deliver,
        })
        .expect("deliver stale gen-1 reply");
    let settled_before = cluster.settlements.len();
    cluster.record_events(&stale_reply_events);
    assert_eq!(
        cluster.settlements.len(),
        settled_before,
        "stale gen-1 reply must not settle any new call"
    );

    let stale_settlement = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: gen2_host.clone(),
            actor: CallTargetActor::Primary,
            method: CallMethod::HoldAndStop(50),
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: Some(gen1_rt),
        },
    );
    let fresh_value = cluster.call_and_settle(
        CALLER_ID,
        OutboundCallSpec {
            target: gen2_host,
            actor: CallTargetActor::Primary,
            method: CallMethod::Value,
            authenticity: ProofAuthenticity::Authentic,
            binding_runtime_override: None,
        },
    );
    let (primary, sibling, _, _) = cluster.read_host_state();
    gen1.settlements.push(stale_settlement);
    gen1.settlements.push(fresh_value);
    ParityTranscript {
        case: ParityCase::SaturatedShutdownAndStaleReplayIsolation,
        settlements: gen1.settlements,
        host_counter_after: primary,
        sibling_counter_after: sibling,
        runtime_transition: RuntimeEpochTransition::Advanced,
        isolation: IsolationDomain::DeterministicSim,
    }
}
