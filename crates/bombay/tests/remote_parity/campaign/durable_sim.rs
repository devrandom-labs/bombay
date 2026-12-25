//! Deterministic durable host: a real [`App`](crate::App) with the production outbox relay and
//! recipient deduplication, driven on a current-thread runtime that has no time and no I/O driver.
//!
//! A crash drops the host. Only the [`Store`] in its [`DurableSimConfig`] outlives it.

use core::convert::Infallible;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU128};
use core::time::Duration;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::{RawEventStore, Store};
use serde::Serialize;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, yield_now};

use crate::application::{App, HostedAggregate, RunningApp};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence};
use crate::durable::{
    ConfiguredStore, Decision, EntityRef, Handled, MnesisOutbox, Namespace, OrdinaryCommandId,
    OutboxDelivery,
};
use crate::ports::identity::{
    OperationPermission, ProofSubject, ProtocolName, RequestBinding, TenantId,
};
use crate::ports::outbox::{
    CommandId, HostingEpoch, OutboxDispatch, OutboxDraft, OutboxPort, OutboxRelay,
    OutboxRelayConfig, OutboxRetryPolicy, OutboxTime, OutboxTransportPort, OwnedOutboxRoute,
    OwnedOutboxStamp, OwnedStreamScope, PublicationAck, PublicationConfirmation,
    PublicationOutcome, TerminalPoisonDisposition,
};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::prelude::Hosted;
use crate::remote::{DEFAULT_MESH_WIRE_LIMITS, OutboxDeliveryOutcome, json, outbox_protocol_name};
use crate::remote_adapter::envelope;
use crate::remote_adapter::outbox::{OUTBOX_DELIVER_OPERATION, WireOutboxReply, WireOutboxRequest};
use crate::sim::{HostInput, HostStep, SimHost};
use crate::testing::SimulatedMeshIdentity;

use super::super::sim_runner::{
    CALL_DEADLINE, PACKET_LIMIT, REPLAY_CAPACITY, SECRET, SimRoute, protocol_name, proves_reply,
    proves_request, request_binding, signed_datagram, sim_deployment, sim_network,
};
use super::durable_ledger::{Credit, LedgerState, OriginLedger, RecipientLedger};
use super::law::CallId;

/// Scheduler passes of one host turn, as in the `durable_whitebox` simulation.
const TURN_YIELDS: usize = 32;
const ORIGIN_FAMILY: &str = "campaign-origin";
const RECIPIENT_FAMILY: &str = "campaign-recipient";
const LEDGER_ID: &str = "ledger";
const READER_ROUTE: SimRoute<'static> = SimRoute {
    protocol: "LedgerReader",
    operation: "settled",
    permission: OperationPermission::Send,
};
/// Later than every retry deadline, so a read at this time sees each row that is not settled.
const BACKLOG_HORIZON: OutboxTime = OutboxTime::from_unix_millis(u64::MAX / 2);

/// Whether the recipient executes a delivery through its production deduplication (`OUT-05`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RecipientDedup {
    Token,
    /// Defect inversion: each delivery runs under a fresh command identity.
    Bypassed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DurableSimRole {
    Origin,
    Recipient(RecipientDedup),
}

pub(super) struct DurableSimConfig {
    role: DurableSimRole,
    store: Store<InMemoryStore>,
}

impl DurableSimConfig {
    pub(super) fn new(role: DurableSimRole) -> Self {
        Self {
            role,
            store: InMemoryStore::new().into_store(),
        }
    }
}

/// The recipient endpoint is resolved for each send, as discovery does for the production relay.
#[derive(Debug)]
pub(super) enum DurableSimInput {
    Commit(Credit),
    DrainOutbox { recipient: Endpoint },
    ReadSettled { call: CallId, recipient: Endpoint },
    ReportLedger,
}

/// What one completed relay cycle left behind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DrainedOutbox {
    pub(super) remaining: usize,
    pub(super) quarantined: usize,
    pub(super) fenced: usize,
}

#[derive(Debug)]
pub(super) enum DurableSimObservation {
    Committed(CallId),
    Dispatched(CallId),
    Published(CallId),
    Applied { call: CallId, value: u64 },
    Deduplicated(CallId),
    Settled { call: CallId, value: Option<u64> },
    Ledger(LedgerState),
    ReceiptLost,
    ReplayRejected,
    OutboxDrained(DrainedOutbox),
}

type Observed<'step, 'network> = &'step mut HostStep<'network, DurableSimObservation>;
type LedgerApp<Ledger> =
    RunningApp<(HostedAggregate<Ledger, InMemoryStore>, ()), ConfiguredStore<InMemoryStore>>;

/// Run `future` to its end in one host turn. It never waits for a packet or for the clock.
fn settle<Output>(runtime: &Runtime, future: impl Future<Output = Output>) -> Output {
    runtime.block_on(async {
        tokio::select! {
            biased;
            output = future => output,
            () = pass_turn() => panic!("a host-local operation must settle within one turn"),
        }
    })
}

async fn pass_turn() {
    for _ in 0..TURN_YIELDS {
        yield_now().await;
    }
}

fn outbox_route(protocol: &ProtocolName) -> SimRoute<'_> {
    SimRoute {
        protocol: protocol.as_str(),
        operation: OUTBOX_DELIVER_OPERATION,
        permission: OperationPermission::Send,
    }
}

fn ledger_namespace(family: &str, endpoint: &Endpoint) -> Namespace {
    Namespace::new(
        sim_deployment(),
        TenantId::default(),
        protocol_name(family),
        endpoint.node().clone().into(),
    )
}

/// The identity, session and clock of one booted host.
struct SimNode {
    endpoint: Endpoint,
    identity: SimulatedMeshIdentity,
    sequence: RequestSequence,
    now: Duration,
}

impl SimNode {
    fn boot(endpoint: &Endpoint, now: Duration) -> Self {
        Self {
            endpoint: endpoint.clone(),
            identity: SimulatedMeshIdentity::new(
                endpoint.node().clone(),
                sim_deployment(),
                sim_network(),
                SECRET,
            ),
            sequence: RequestSequence::default(),
            now,
        }
    }

    fn relay_time(&self) -> OutboxTime {
        let millis = u64::try_from(self.now.as_millis()).expect("simulated time fits in u64");
        OutboxTime::from_unix_millis(millis)
    }

    /// Sign and send one request. The returned binding is open until its reply or its deadline;
    /// `None` means that the network refused the handoff, so nothing was sent.
    fn send_request<Body: Serialize>(
        &mut self,
        recipient: &Endpoint,
        route: &SimRoute<'_>,
        body: &Body,
        step: Observed<'_, '_>,
    ) -> Option<RequestBinding> {
        let sequence = self
            .sequence
            .issue()
            .expect("simulator sequence never exhausts");
        let binding = request_binding(&self.endpoint, recipient, route, sequence);
        let protected = envelope::encode_request(&binding, body).expect("encode request");
        let datagram = signed_datagram(&self.identity, &protected, ProofSubject::Request(&binding));
        match step.try_send(recipient, datagram) {
            Handoff::Enqueued => Some(binding),
            Handoff::Uncertain { .. } => {
                step.observe(DurableSimObservation::ReceiptLost);
                Some(binding)
            }
            Handoff::Refused { .. } => None,
        }
    }

    fn send_reply<Body: Serialize>(
        &self,
        caller: &Endpoint,
        binding: &RequestBinding,
        body: &Body,
        step: Observed<'_, '_>,
    ) {
        let protected = envelope::encode_reply(binding, body).expect("encode reply");
        let datagram = signed_datagram(&self.identity, &protected, ProofSubject::Reply(binding));
        if matches!(step.try_send(caller, datagram), Handoff::Uncertain { .. }) {
            step.observe(DurableSimObservation::ReceiptLost);
        }
    }
}

struct PendingPublication {
    dispatch: OutboxDispatch,
    answer: oneshot::Sender<PublicationOutcome>,
}

/// Production [`OutboxTransportPort`] seam: the host sends each dispatch as a signed packet and
/// answers it. Dropping the answer, at the deadline or in a crash, is `Uncertain`, never a refusal.
struct SimOutboxTransport {
    outbound: mpsc::Sender<PendingPublication>,
}

impl OutboxTransportPort for SimOutboxTransport {
    type Error = Infallible;

    async fn publish(&self, dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Infallible> {
        let (answer, answered) = oneshot::channel();
        let queued = self
            .outbound
            .send(PendingPublication {
                dispatch: dispatch.clone(),
                answer,
            })
            .await;
        if queued.is_err() {
            return Ok(PublicationOutcome::Uncertain);
        }
        Ok(answered.await.unwrap_or(PublicationOutcome::Uncertain))
    }
}

enum AwaitedReply {
    Publication {
        call: CallId,
        pending: Box<PendingPublication>,
    },
    Settled(CallId),
}

struct OpenRequest {
    binding: RequestBinding,
    deadline: Duration,
    awaited: AwaitedReply,
}

struct OriginHost {
    _app: LedgerApp<OriginLedger>,
    entity: EntityRef<OriginLedger, InMemoryStore>,
    epoch: HostingEpoch,
    outbox: Arc<MnesisOutbox<InMemoryStore>>,
    relay: OutboxRelay<MnesisOutbox<InMemoryStore>, SimOutboxTransport>,
    outbound: mpsc::Receiver<PendingPublication>,
    drain: Option<ActiveDrain>,
    open: BTreeMap<u64, OpenRequest>,
}

struct ActiveDrain {
    recipient: Endpoint,
    cycle: JoinHandle<DrainedOutbox>,
}

impl OriginHost {
    async fn boot(store: Store<InMemoryStore>, endpoint: &Endpoint) -> Self {
        let app = App::new()
            .store(store)
            .actor(OriginLedger.namespace(ledger_namespace(ORIGIN_FAMILY, endpoint)))
            .start()
            .await
            .expect("the origin application starts");
        let entity = app.entity::<OriginLedger, _>(LEDGER_ID);
        let epoch = entity
            .activate()
            .await
            .expect("the origin writer activates");
        let outbox = Arc::new(app.outbox_for::<OriginLedger, _>());
        let (sender, outbound) = mpsc::channel(PACKET_LIMIT.get());
        // The standard policy quarantines a row at its fifth unresolved attempt, which a plan with
        // five drains under a cut reaches.
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(64).expect("positive attempts"),
            Duration::from_millis(50),
            Duration::from_millis(200),
            TerminalPoisonDisposition::Quarantine,
        )
        .expect("ordered backoff bounds");
        let relay = OutboxRelay::new(
            Arc::clone(&outbox),
            Arc::new(SimOutboxTransport { outbound: sender }),
            OutboxRelayConfig::standard().with_retry(retry),
        );
        Self {
            _app: app,
            entity,
            epoch,
            outbox,
            relay,
            outbound,
            drain: None,
            open: BTreeMap::new(),
        }
    }

    /// Commit the event and its outbox intent in one append.
    ///
    /// The relay pages rows in token order, so the call chooses the command identity: a random one
    /// would reorder a backlog between two runs of one seed. Bit 0 is reserved for reminders.
    async fn commit(&self, credit: Credit, recipient: OwnedStreamScope) {
        let issued = self
            .entity
            .issue_command_id()
            .await
            .expect("the open window issues a command identity");
        let discriminator = u128::from(credit.call.0)
            .checked_mul(2)
            .and_then(NonZeroU128::new)
            .expect("call identities start at one");
        let command =
            OrdinaryCommandId::try_from(CommandId::new(issued.get().generation(), discriminator))
                .expect("an even discriminator is an ordinary command");
        let payload = serde_json::to_vec(&credit).expect("encode credit");
        let draft = OutboxDraft::new(
            OwnedOutboxRoute::Durable {
                recipient,
                acknowledgement: PublicationAck::RecipientCommitted,
            },
            payload.clone(),
        );
        let handled = self
            .entity
            .handle_with_id_and_outbox(command, &payload, credit, &[draft])
            .await
            .expect("the origin commits its intent");
        assert!(
            matches!(handled, Handled::Decided(Decision::Changed(_))),
            "a new command identity commits a new event"
        );
    }

    fn start_drain(&mut self, runtime: &Runtime, recipient: Endpoint, now: OutboxTime) {
        assert!(self.drain.is_none(), "one relay cycle runs at a time");
        let relay = self.relay.clone();
        let outbox = Arc::clone(&self.outbox);
        let origin = self.entity.outbox_scope();
        let epoch = self.epoch;
        let cycle = runtime.spawn(async move {
            let report = relay
                .drain_origin(&origin, epoch, now)
                .await
                .expect("the in-memory store loads the backlog");
            let backlog = outbox
                .load_actionable(&origin, BACKLOG_HORIZON, None, PACKET_LIMIT)
                .await
                .expect("the in-memory store loads the backlog");
            DrainedOutbox {
                remaining: backlog.records().len(),
                quarantined: report.quarantined,
                fenced: report.fenced,
            }
        });
        self.drain = Some(ActiveDrain { recipient, cycle });
    }

    /// Run the relay until it only waits for packets, and send every dispatch it hands over.
    fn pump(&mut self, runtime: &Runtime, node: &mut SimNode, step: Observed<'_, '_>) {
        loop {
            runtime.block_on(pass_turn());
            let Some(drain) = &self.drain else { return };
            if drain.cycle.is_finished() {
                let ActiveDrain { cycle, .. } = self.drain.take().expect("the finished cycle");
                let drained = settle(runtime, cycle).expect("the relay cycle does not panic");
                step.observe(DurableSimObservation::OutboxDrained(drained));
                return;
            }
            let recipient = drain.recipient.clone();
            let Ok(pending) = self.outbound.try_recv() else {
                assert!(
                    !self.open.is_empty(),
                    "an unfinished relay cycle waits for an open publication"
                );
                return;
            };
            self.send_publication(pending, &recipient, node, step);
        }
    }

    fn send_publication(
        &mut self,
        pending: PendingPublication,
        recipient: &Endpoint,
        node: &mut SimNode,
        step: Observed<'_, '_>,
    ) {
        let intent = pending.dispatch.intent();
        let OwnedOutboxRoute::Durable {
            recipient: scope,
            acknowledgement,
        } = intent.route()
        else {
            panic!("the campaign commits only durable routes");
        };
        let credit: Credit =
            serde_json::from_slice(intent.payload()).expect("the origin encoded this credit");
        let body = WireOutboxRequest::from_dispatch(&pending.dispatch, scope, *acknowledgement);
        let protocol = outbox_protocol_name(scope.family()).expect("valid outbox family");
        step.observe(DurableSimObservation::Dispatched(credit.call));
        if let Some(binding) = node.send_request(recipient, &outbox_route(&protocol), &body, step) {
            let awaited = AwaitedReply::Publication {
                call: credit.call,
                pending: Box::new(pending),
            };
            self.await_reply(binding, node.now, awaited);
        }
    }

    fn read_settled(
        &mut self,
        call: CallId,
        recipient: &Endpoint,
        node: &mut SimNode,
        step: Observed<'_, '_>,
    ) {
        if let Some(binding) = node.send_request(recipient, &READER_ROUTE, &call, step) {
            self.await_reply(binding, node.now, AwaitedReply::Settled(call));
        }
    }

    fn await_reply(&mut self, binding: RequestBinding, now: Duration, awaited: AwaitedReply) {
        self.open.insert(
            binding.sequence,
            OpenRequest {
                binding,
                deadline: now + CALL_DEADLINE,
                awaited,
            },
        );
    }

    /// Settle the open request that `datagram` answers. Any other packet is stale and ignored.
    fn receive(&mut self, datagram: &Datagram, node: &SimNode, step: Observed<'_, '_>) {
        let Some(sequence) = self
            .open
            .iter()
            .find(|(_, request)| proves_reply(&node.identity, datagram, &request.binding))
            .map(|(sequence, _)| *sequence)
        else {
            return;
        };
        let request = self.open.remove(&sequence).expect("the matched request");
        match request.awaited {
            AwaitedReply::Publication { call, pending } => {
                let reply: WireOutboxReply =
                    envelope::decode_reply(datagram.protected(), &request.binding)
                        .expect("a proven publication reply decodes");
                assert!(
                    reply.matches_dispatch(&pending.dispatch),
                    "a proven reply names its own attempt"
                );
                let outcome = PublicationOutcome::from(reply.outcome);
                if outcome
                    == PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted)
                {
                    step.observe(DurableSimObservation::Published(call));
                }
                pending
                    .answer
                    .send(outcome)
                    .expect("the relay awaits each open publication");
            }
            AwaitedReply::Settled(call) => {
                let value = envelope::decode_reply(datagram.protected(), &request.binding)
                    .expect("a proven read reply decodes");
                step.observe(DurableSimObservation::Settled { call, value });
            }
        }
    }
}

/// One decoded and routed request, in the order of the production `admit_outbox`.
struct InboundLedgerRequest {
    binding: RequestBinding,
    body: LedgerRequest,
}

enum LedgerRequest {
    Deliver {
        stamp: OwnedOutboxStamp,
        payload: Arc<[u8]>,
    },
    ReadSettled(CallId),
}

struct RecipientHost {
    _app: LedgerApp<RecipientLedger>,
    entity: EntityRef<RecipientLedger, InMemoryStore>,
    dedup: RecipientDedup,
    replay: ReplayWindow,
}

impl RecipientHost {
    async fn boot(store: Store<InMemoryStore>, endpoint: &Endpoint, dedup: RecipientDedup) -> Self {
        let app = App::new()
            .store(store)
            .actor(RecipientLedger.namespace(ledger_namespace(RECIPIENT_FAMILY, endpoint)))
            .start()
            .await
            .expect("the recipient application starts");
        let entity = app.entity::<RecipientLedger, _>(LEDGER_ID);
        Self {
            _app: app,
            entity,
            dedup,
            replay: ReplayWindow::new(REPLAY_CAPACITY),
        }
    }

    /// Check the wire limits and the whole route, as production does before it verifies a proof.
    fn decode(&self, packet: InboundPacket<'_>, node: &SimNode) -> Option<InboundLedgerRequest> {
        let protected = packet.datagram.protected();
        json::check(
            protected,
            packet.datagram.proof(),
            &DEFAULT_MESH_WIRE_LIMITS,
        )
        .ok()?;
        let binding = envelope::decode_request_head(protected).ok()?.binding;
        let routed_by = |route: &SimRoute<'_>| {
            binding == request_binding(packet.from, &node.endpoint, route, binding.sequence)
        };
        let served = outbox_protocol_name(RECIPIENT_FAMILY).expect("valid outbox family");
        let body = if routed_by(&outbox_route(&served)) {
            let request = envelope::decode_request_as::<WireOutboxRequest>(protected).ok()?;
            let delivery = request.arguments.into_validated()?;
            if delivery.recipient != self.entity.outbox_scope() {
                return None;
            }
            LedgerRequest::Deliver {
                stamp: delivery.stamp,
                payload: delivery.payload,
            }
        } else if routed_by(&READER_ROUTE) {
            LedgerRequest::ReadSettled(envelope::decode_request_as(protected).ok()?.arguments)
        } else {
            return None;
        };
        Some(InboundLedgerRequest { binding, body })
    }

    /// Admit in production order: decode, route, proof, replay window, then the responder.
    fn receive(
        &mut self,
        packet: InboundPacket<'_>,
        runtime: &Runtime,
        node: &SimNode,
        step: Observed<'_, '_>,
    ) {
        let Some(InboundLedgerRequest { binding, body }) = self.decode(packet, node) else {
            return;
        };
        let InboundPacket { from, datagram } = packet;
        if !proves_request(&node.identity, datagram, &binding) {
            return;
        }
        match self.replay.reserve(&binding.caller, binding.sequence) {
            Ok(()) => {}
            Err(ReplayRefusal::Replayed) => {
                step.observe(DurableSimObservation::ReplayRejected);
                return;
            }
            Err(refusal) => panic!("the campaign only replays a packet, got {refusal:?}"),
        }
        match body {
            LedgerRequest::Deliver { stamp, payload } => {
                let outcome = settle(runtime, self.deliver(&stamp, &payload, step));
                let reply = WireOutboxReply::new(stamp.epoch(), stamp.revision(), outcome);
                node.send_reply(from, &binding, &reply, step);
            }
            LedgerRequest::ReadSettled(call) => {
                let ledger = self.report(runtime);
                node.send_reply(from, &binding, &ledger.settled.get(&call), step);
            }
        }
    }

    async fn deliver(
        &self,
        stamp: &OwnedOutboxStamp,
        payload: &[u8],
        step: Observed<'_, '_>,
    ) -> OutboxDeliveryOutcome {
        let credit: Credit = serde_json::from_slice(payload).expect("the origin sent a credit");
        let handled = match self.dedup {
            RecipientDedup::Token => {
                let delivery = OutboxDelivery {
                    token: stamp.token(),
                    payload,
                };
                self.entity.deliver_outbox(delivery, credit).await
            }
            RecipientDedup::Bypassed => self.entity.handle(credit).await.map(Handled::Decided),
        };
        match handled.expect("the in-memory recipient settles each delivery") {
            Handled::Decided(Decision::Changed(state)) => {
                step.observe(DurableSimObservation::Applied {
                    call: credit.call,
                    value: state.settled[&credit.call],
                });
                OutboxDeliveryOutcome::Committed
            }
            Handled::Decided(Decision::NoOp(_)) => {
                panic!("a credit always changes the ledger")
            }
            Handled::Decided(Decision::Rejected(rejection)) => match rejection {},
            Handled::Recorded(_) => {
                step.observe(DurableSimObservation::Deduplicated(credit.call));
                OutboxDeliveryOutcome::Recorded
            }
        }
    }

    fn report(&self, runtime: &Runtime) -> LedgerState {
        settle(runtime, self.entity.state()).expect("the in-memory recipient reads its ledger")
    }
}

#[derive(Clone, Copy)]
struct InboundPacket<'packet> {
    from: &'packet Endpoint,
    datagram: &'packet Datagram,
}

enum LedgerRole {
    Origin(Box<OriginHost>),
    Recipient(Box<RecipientHost>),
}

/// `runtime` is the first field: a crash drops every task before the handles that wait for them.
pub(super) struct DurableSimHost {
    runtime: Runtime,
    node: SimNode,
    role: LedgerRole,
}

impl SimHost for DurableSimHost {
    type Config = DurableSimConfig;
    type Input = DurableSimInput;
    type Observation = DurableSimObservation;
    type StartupError = io::Error;

    fn boot(config: &Self::Config, endpoint: &Endpoint, now: Duration) -> io::Result<Self> {
        let runtime = Builder::new_current_thread().build()?;
        let store = config.store.clone();
        let role = match config.role {
            DurableSimRole::Origin => LedgerRole::Origin(Box::new(settle(
                &runtime,
                OriginHost::boot(store, endpoint),
            ))),
            DurableSimRole::Recipient(dedup) => LedgerRole::Recipient(Box::new(settle(
                &runtime,
                RecipientHost::boot(store, endpoint, dedup),
            ))),
        };
        Ok(Self {
            runtime,
            node: SimNode::boot(endpoint, now),
            role,
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        let Self {
            runtime,
            node,
            role,
        } = self;
        if let HostInput::Tick(now) = input {
            node.now = now;
        }
        match role {
            LedgerRole::Origin(origin) => {
                match input {
                    HostInput::Local(DurableSimInput::Commit(credit)) => {
                        let recipient = OwnedStreamScope::new(
                            sim_deployment().as_str(),
                            RECIPIENT_FAMILY,
                            LEDGER_ID.as_bytes(),
                        );
                        settle(runtime, origin.commit(credit, recipient));
                        step.observe(DurableSimObservation::Committed(credit.call));
                    }
                    HostInput::Local(DurableSimInput::DrainOutbox { recipient }) => {
                        origin.start_drain(runtime, recipient, node.relay_time());
                    }
                    HostInput::Local(DurableSimInput::ReadSettled { call, recipient }) => {
                        origin.read_settled(call, &recipient, node, step);
                    }
                    HostInput::Local(DurableSimInput::ReportLedger) => {
                        panic!("the campaign reads the ledger of the recipient")
                    }
                    HostInput::Packet { datagram, .. } => origin.receive(&datagram, node, step),
                    HostInput::Tick(now) => origin.open.retain(|_, open| open.deadline > now),
                }
                origin.pump(runtime, node, step);
            }
            LedgerRole::Recipient(recipient) => match input {
                HostInput::Local(DurableSimInput::ReportLedger) => {
                    step.observe(DurableSimObservation::Ledger(recipient.report(runtime)));
                }
                HostInput::Local(refused) => panic!("only the caller accepts {refused:?}"),
                HostInput::Packet { from, datagram } => {
                    let packet = InboundPacket {
                        from: &from,
                        datagram: &datagram,
                    };
                    recipient.receive(packet, runtime, node, step);
                }
                HostInput::Tick(_) => {}
            },
        }
    }
}
