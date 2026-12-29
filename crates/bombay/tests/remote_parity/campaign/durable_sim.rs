//! Deterministic durable host: a real [`App`](crate::App) with the production job queue and
//! recipient deduplication, driven on a current-thread runtime without an I/O driver. A queue
//! reads campaign time from a manual clock; the timers of the runtime only pace its cycles.
//!
//! A crash drops the host. Only the [`Store`] in its [`DurableSimConfig`] outlives it.

use core::future::Future;
use core::mem;
use core::num::{NonZeroU32, NonZeroU64};
use core::time::Duration;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::{RawEventStore, Store};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, yield_now};
use tokio::time::sleep;

use crate::application::{App, RunningApp};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence};
use crate::durable::{Decision, Entities, EntityRef, Handled, Namespace, StoreConfig};
use crate::ports::identity::{
    DeploymentId, NodeAid, OperationPermission, ProofSubject, ProtocolName, RequestBinding,
    TenantId,
};
use crate::ports::job::{
    EventOrigin, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome, JobWorker, Occurrence,
    PersistentTimestamp, PriorAttempt,
};
use crate::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use crate::prelude::Hosted;
use crate::remote::{DEFAULT_MESH_WIRE_LIMITS, JobDeliveryOutcome, job_protocol_name, json};
use crate::remote_adapter::envelope;
use crate::remote_adapter::job::{JOB_DELIVER_OPERATION, WireJobReply, WireJobRequest, WireJobRun};
use crate::sim::{HostInput, HostStep, SimHost};
use crate::testing::SimulatedMeshIdentity;

use super::super::sim_runner::{
    CALL_DEADLINE, PACKET_LIMIT, REPLAY_CAPACITY, SECRET, SimRoute, protocol_name, proves_reply,
    proves_request, request_binding, signed_datagram, sim_deployment, sim_network,
};
use super::credit_jobs::{CreditJobs, CreditOrigin, commit_credit, credit_of, credit_queue};
use super::durable_evidence::{
    Credit, DirectCredit, DrainedJobs, DrainedWakes, QuarantineCause, StoppedCredit,
};
use super::durable_ledger::{
    CampaignCodec, CodecRelease, LedgerState, OriginLedger, RecipientLedger, Wake,
};
use super::job_cycle::{CYCLE_PAUSE, SharedAttempts};
use super::law::{C06_RECOVERED_AT_MS, CallId, WakeSubject};
use super::wake_subjects::{SubjectEntity, WakeHost, credit_subject, seed_subjects, subject_id};

/// Scheduler passes of one host turn, as in the `durable_whitebox` simulation.
const TURN_YIELDS: usize = 32;
/// Pauses in which a relay cycle must reach its next packet or its end: ten seconds in all.
const CYCLE_PAUSES: u32 = 10_000;
pub(super) const ORIGIN_FAMILY: &str = "campaign-origin";
pub(super) const RECIPIENT_FAMILY: &str = "campaign-recipient";
pub(super) const LEDGER_ID: &str = "ledger";
const READER_ROUTE: SimRoute<'static> = SimRoute {
    protocol: "LedgerReader",
    operation: "settled",
    permission: OperationPermission::Send,
};
const DIRECT_ROUTE: SimRoute<'static> = SimRoute {
    protocol: "DirectLedger",
    operation: "credit",
    permission: OperationPermission::Send,
};

/// Whether the recipient executes a delivery through its production deduplication (`OUT-05`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RecipientDedup {
    Job,
    /// Defect inversion: each delivery runs under a fresh command identity.
    Bypassed,
}

pub(super) enum DurableSimRole {
    Origin,
    Recipient {
        dedup: RecipientDedup,
        /// Read at each boot, so a new release deploys with the next restart.
        codec: Arc<Mutex<CodecRelease>>,
    },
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

    pub(super) fn store(&self) -> Store<InMemoryStore> {
        self.store.clone()
    }
}

/// Write the persisted state of both C-06 subjects before the simulated host reads them.
pub(super) fn seed_sim_subjects(store: Store<InMemoryStore>, host: &Endpoint) -> io::Result<()> {
    let namespace = ledger_namespace(sim_deployment(), RECIPIENT_FAMILY, host.node());
    Builder::new_current_thread()
        .enable_time()
        .build()?
        .block_on(seed_subjects(store, namespace));
    Ok(())
}

/// The recipient endpoint is resolved for each send, as discovery does for the production relay.
#[derive(Debug)]
pub(super) enum DurableSimInput {
    Commit(Credit),
    DrainJobs {
        recipient: Endpoint,
    },
    ReadSettled {
        call: CallId,
        recipient: Endpoint,
    },
    ReportLedger,
    CallDirect {
        direct: DirectCredit,
        recipient: Endpoint,
    },
    DrainWakes(WakeSubject),
}

/// The signed reply of a ledger. A quarantine is an authoritative answer: nothing was applied.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LedgerReply {
    Applied(u64),
    Settled(Option<u64>),
    Quarantined(QuarantineCause),
}

#[derive(Debug)]
pub(super) enum DurableSimObservation {
    Committed(CallId),
    Dispatched(CallId),
    Published(CallId),
    Applied {
        call: CallId,
        value: u64,
    },
    Deduplicated(CallId),
    Settled {
        call: CallId,
        value: Option<u64>,
    },
    Ledger(LedgerState),
    ReceiptLost,
    ReplayRejected,
    JobsDrained(DrainedJobs),
    Quarantined {
        call: CallId,
        subject: WakeSubject,
        cause: QuarantineCause,
    },
    CreditStopped(StoppedCredit),
    Answered {
        call: CallId,
        reply: LedgerReply,
    },
    Woke {
        subject: WakeSubject,
        wake: Wake,
    },
    WakesDrained(DrainedWakes),
}

type Observed<'step, 'network> = &'step mut HostStep<'network, DurableSimObservation>;
type RecipientEntity = SubjectEntity;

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

fn job_route(protocol: &ProtocolName) -> SimRoute<'_> {
    SimRoute {
        protocol: protocol.as_str(),
        operation: JOB_DELIVER_OPERATION,
        permission: OperationPermission::Send,
    }
}

pub(super) fn ledger_namespace(
    deployment: DeploymentId,
    family: &str,
    node: &NodeAid,
) -> Namespace {
    Namespace::new(
        deployment,
        TenantId::default(),
        protocol_name(family),
        node.clone().into(),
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

    fn relay_time(&self) -> PersistentTimestamp {
        let millis = u64::try_from(self.now.as_millis()).expect("simulated time fits in u64");
        PersistentTimestamp::from_unix_millis(millis)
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

/// One dispatched job whose answer the queue awaits.
struct PendingDelivery {
    credit: Credit,
    request: WireJobRequest,
    awaited: AwaitedDelivery,
}

struct AwaitedDelivery {
    run: WireJobRun,
    answer: oneshot::Sender<JobOutcome>,
}

/// Production [`JobWorker`] seam: the host sends each dispatch as a signed packet and answers it.
/// Dropping the answer, at the deadline or in a crash, leaves the job to the retry policy.
#[derive(Clone)]
struct SimJobTransport {
    outbound: mpsc::Sender<PendingDelivery>,
}

impl JobWorker<CreditJobs> for SimJobTransport {
    type Error = oneshot::error::RecvError;

    async fn run(&self, attempt: JobAttempt<Credit>) -> Result<JobOutcome, Self::Error> {
        let (answer, answered) = oneshot::channel();
        // A closed channel drops the answer, which the queue reads as any other lost one.
        let _closed = self
            .outbound
            .send(PendingDelivery {
                credit: *attempt.payload(),
                request: WireJobRequest::from_attempt(&attempt),
                awaited: AwaitedDelivery {
                    run: WireJobRun::of(&attempt),
                    answer,
                },
            })
            .await;
        answered.await
    }
}

enum AwaitedReply {
    Delivery {
        call: CallId,
        awaited: AwaitedDelivery,
    },
    Settled(CallId),
    Direct(CallId),
}

struct OpenRequest {
    binding: RequestBinding,
    deadline: Duration,
    awaited: AwaitedReply,
}

struct OriginHost {
    _app: RunningApp,
    entity: EntityRef<OriginLedger>,
    store: Store<InMemoryStore>,
    namespace: Namespace,
    transport: SimJobTransport,
    outbound: mpsc::Receiver<PendingDelivery>,
    drain: Option<ActiveDrain>,
    open: BTreeMap<u64, OpenRequest>,
}

struct ActiveDrain {
    recipient: Endpoint,
    cycle: JoinHandle<DrainedJobs>,
    attempts: SharedAttempts<CreditJobs>,
    dispatch: Dispatch,
}

/// The deliveries of one relay cycle.
enum Dispatch {
    /// Received from the queue, which runs due jobs in no fixed order.
    Collecting(Vec<PendingDelivery>),
    Sent,
}

impl ActiveDrain {
    /// The deliveries of the cycle in the order of their calls, once the queue has handed over
    /// every one: any other order would differ between two runs of one seed.
    fn collect(
        &mut self,
        outbound: &mut mpsc::Receiver<PendingDelivery>,
    ) -> Option<Vec<PendingDelivery>> {
        let Dispatch::Collecting(pending) = &mut self.dispatch else {
            return None;
        };
        while let Ok(delivery) = outbound.try_recv() {
            pending.push(delivery);
        }
        if self.attempts.lock().due != Some(pending.len()) {
            return None;
        }
        let mut all = mem::take(pending);
        all.sort_unstable_by_key(|delivery| delivery.credit.call);
        self.dispatch = Dispatch::Sent;
        Some(all)
    }
}

impl OriginHost {
    async fn boot(store: Store<InMemoryStore>, endpoint: &Endpoint) -> Self {
        let namespace = ledger_namespace(sim_deployment(), ORIGIN_FAMILY, endpoint.node());
        let mut app = App::begin()
            .store(StoreConfig::new(store.clone()).namespace(namespace.clone()))
            .open()
            .await
            .expect("the origin application starts");
        let entities = app
            .entity(OriginLedger.namespace(namespace.clone()))
            .await
            .expect("the origin application starts");
        let app = app.ready().await.expect("the origin application starts");
        let entity = entities.get(LEDGER_ID);
        let (sender, outbound) = mpsc::channel(PACKET_LIMIT.get());
        Self {
            _app: app,
            entity,
            store,
            namespace,
            transport: SimJobTransport { outbound: sender },
            outbound,
            drain: None,
            open: BTreeMap::new(),
        }
    }

    fn start_drain(&mut self, runtime: &Runtime, recipient: Endpoint, now: PersistentTimestamp) {
        assert!(self.drain.is_none(), "one relay cycle runs at a time");
        let origin = CreditOrigin {
            store: self.store.clone(),
            namespace: self.namespace.clone(),
        };
        let transport = self.transport.clone();
        let attempts = SharedAttempts::<CreditJobs>::default();
        let observed = Arc::clone(&attempts);
        let cycle =
            runtime.spawn(async move { origin.relay(transport, now, observed).await.drained });
        self.drain = Some(ActiveDrain {
            recipient,
            cycle,
            attempts,
            dispatch: Dispatch::Collecting(Vec::new()),
        });
    }

    /// Run the relay until it only waits for packets, and send every delivery it hands over.
    fn pump(&mut self, runtime: &Runtime, node: &mut SimNode, step: Observed<'_, '_>) {
        for _ in 0..CYCLE_PAUSES {
            let Some(drain) = &mut self.drain else { return };
            if drain.cycle.is_finished() {
                let ActiveDrain { cycle, .. } = self.drain.take().expect("the finished cycle");
                let drained = settle(runtime, cycle).expect("the relay cycle does not panic");
                step.observe(DurableSimObservation::JobsDrained(drained));
                return;
            }
            if let Some(deliveries) = drain.collect(&mut self.outbound) {
                let recipient = drain.recipient.clone();
                for delivery in deliveries {
                    self.send_delivery(delivery, &recipient, node, step);
                }
            }
            if self.awaits_a_delivery() {
                return;
            }
            runtime.block_on(async { sleep(CYCLE_PAUSE).await });
        }
        panic!("a relay cycle without an open delivery must end");
    }

    fn awaits_a_delivery(&self) -> bool {
        self.open
            .values()
            .any(|request| matches!(request.awaited, AwaitedReply::Delivery { .. }))
    }

    fn send_delivery(
        &mut self,
        delivery: PendingDelivery,
        recipient: &Endpoint,
        node: &mut SimNode,
        step: Observed<'_, '_>,
    ) {
        let PendingDelivery {
            credit: Credit { call, .. },
            request,
            awaited,
        } = delivery;
        let protocol = job_protocol_name(&credit_queue()).expect("a valid queue route");
        step.observe(DurableSimObservation::Dispatched(call));
        if let Some(binding) = node.send_request(recipient, &job_route(&protocol), &request, step) {
            self.await_reply(binding, node.now, AwaitedReply::Delivery { call, awaited });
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

    fn call_direct(
        &mut self,
        direct: DirectCredit,
        recipient: &Endpoint,
        node: &mut SimNode,
        step: Observed<'_, '_>,
    ) {
        if let Some(binding) = node.send_request(recipient, &DIRECT_ROUTE, &direct, step) {
            self.await_reply(binding, node.now, AwaitedReply::Direct(direct.credit.call));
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
            AwaitedReply::Delivery { call, awaited } => {
                let AwaitedDelivery { run, answer } = awaited;
                let reply: WireJobReply =
                    envelope::decode_reply(datagram.protected(), &request.binding)
                        .expect("a proven delivery reply decodes");
                assert!(reply.answers(&run), "a proven reply names its own attempt");
                let outcome = JobOutcome::from(reply.outcome);
                if outcome == JobOutcome::Done {
                    step.observe(DurableSimObservation::Published(call));
                }
                answer
                    .send(outcome)
                    .expect("the queue awaits each open delivery");
            }
            AwaitedReply::Settled(call) => {
                let reply = envelope::decode_reply(datagram.protected(), &request.binding)
                    .expect("a proven read reply decodes");
                let LedgerReply::Settled(value) = reply else {
                    panic!("a read answers with the settled value, got {reply:?}");
                };
                step.observe(DurableSimObservation::Settled { call, value });
            }
            AwaitedReply::Direct(call) => {
                let reply = envelope::decode_reply(datagram.protected(), &request.binding)
                    .expect("a proven direct reply decodes");
                step.observe(DurableSimObservation::Answered { call, reply });
            }
        }
    }
}

/// One decoded and routed request, in the order of the production `admit_job`.
struct InboundLedgerRequest {
    binding: RequestBinding,
    body: LedgerRequest,
}

/// One validated job of the credit queue.
struct DeliveredJob {
    run: WireJobRun,
    delivery: JobDelivery,
}

/// The fields of a job frame that a credit's delivery needs. A validated production request
/// keeps them private to its route.
#[derive(Deserialize)]
struct CreditJobFrame {
    queue: Box<str>,
    origin: CreditJobOrigin,
    run: CreditJobRun,
    payload: Box<[u8]>,
}

/// A credit's job always comes from its committed event.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CreditJobOrigin {
    Event {
        stream: Box<[u8]>,
        version: NonZeroU64,
        index: u32,
    },
}

#[derive(Deserialize)]
struct CreditJobRun {
    id: [u8; 32],
    occurrence: CreditOccurrence,
    attempt: NonZeroU32,
}

/// A credit's job never repeats.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CreditOccurrence {
    Single,
}

impl DeliveredJob {
    /// Read the job of a request that production validation accepts.
    fn decode(protected: &[u8]) -> Option<Self> {
        let _accepted = envelope::decode_request_as::<WireJobRequest>(protected)
            .ok()?
            .arguments
            .into_validated()?;
        let CreditJobFrame {
            queue,
            origin,
            run,
            payload,
        } = envelope::decode_request_as(protected).ok()?.arguments;
        let queue = Some(credit_queue()).filter(|served| served.as_str() == &*queue)?;
        let CreditJobOrigin::Event {
            stream,
            version,
            index,
        } = origin;
        let origin = JobOrigin::Event(EventOrigin::new(stream, version, index));
        let id = JobId::from_bytes(run.id);
        let occurrence = match run.occurrence {
            CreditOccurrence::Single => Occurrence::Single,
        };
        let delivery = JobDelivery::received(queue, origin, id, occurrence, payload);
        let attempt = JobAttempt::new(delivery, (), run.attempt, PriorAttempt::Resolved);
        let run = WireJobRun::of(&attempt);
        let (delivery, ()) = attempt.into_parts();
        Some(Self { run, delivery })
    }
}

enum LedgerRequest {
    Deliver(DeliveredJob),
    ReadSettled(CallId),
    Credit(DirectCredit),
}

struct RecipientHost {
    _app: RunningApp,
    entities: Entities<RecipientLedger>,
    entity: RecipientEntity,
    wakes: WakeHost<InMemoryStore>,
    dedup: RecipientDedup,
    replay: ReplayWindow,
}

impl RecipientHost {
    async fn boot(
        store: Store<InMemoryStore>,
        endpoint: &Endpoint,
        dedup: RecipientDedup,
        release: CodecRelease,
    ) -> Self {
        let namespace = ledger_namespace(sim_deployment(), RECIPIENT_FAMILY, endpoint.node());
        let mut app = App::begin()
            .store(
                StoreConfig::new(store.clone())
                    .codec(CampaignCodec::new(release))
                    .namespace(namespace.clone()),
            )
            .open()
            .await
            .expect("the recipient application starts");
        let entities = app
            .entity(RecipientLedger.namespace(namespace.clone()))
            .await
            .expect("the recipient application starts");
        let app = app.ready().await.expect("the recipient application starts");
        let entity = entities.get(LEDGER_ID);
        Self {
            _app: app,
            entities,
            entity,
            wakes: WakeHost {
                store,
                namespace,
                release,
            },
            dedup,
            replay: ReplayWindow::new(REPLAY_CAPACITY),
        }
    }

    /// Check the wire limits and the whole route, as production does before it verifies a proof.
    fn decode(packet: InboundPacket<'_>, node: &SimNode) -> Option<InboundLedgerRequest> {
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
        let served = job_protocol_name(&credit_queue()).expect("a valid queue route");
        let body = if routed_by(&job_route(&served)) {
            LedgerRequest::Deliver(DeliveredJob::decode(protected)?)
        } else if routed_by(&READER_ROUTE) {
            LedgerRequest::ReadSettled(envelope::decode_request_as(protected).ok()?.arguments)
        } else if routed_by(&DIRECT_ROUTE) {
            LedgerRequest::Credit(envelope::decode_request_as(protected).ok()?.arguments)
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
        let Some(InboundLedgerRequest { binding, body }) = Self::decode(packet, node) else {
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
            LedgerRequest::Deliver(job) => {
                let outcome = settle(runtime, self.deliver(&job, step));
                let reply = WireJobReply::new(job.run, outcome);
                node.send_reply(from, &binding, &reply, step);
            }
            LedgerRequest::ReadSettled(call) => {
                let value = self.report(runtime).settled.get(&call).copied();
                node.send_reply(from, &binding, &LedgerReply::Settled(value), step);
            }
            LedgerRequest::Credit(direct) => {
                if let Some(reply) = settle(runtime, self.credit(direct, step)) {
                    node.send_reply(from, &binding, &reply, step);
                }
            }
        }
    }

    async fn deliver(&self, job: &DeliveredJob, step: Observed<'_, '_>) -> JobDeliveryOutcome {
        let credit = credit_of(job.delivery.payload()).expect("the origin sent a credit");
        let handled = match self.dedup {
            RecipientDedup::Job => self.entity.handle_job(&job.delivery, credit).await,
            RecipientDedup::Bypassed => self.entity.handle(credit).await.map(Handled::Decided),
        };
        match handled.expect("the in-memory recipient settles each delivery") {
            Handled::Decided(Decision::Changed(state)) => {
                step.observe(DurableSimObservation::Applied {
                    call: credit.call,
                    value: state.settled[&credit.call],
                });
                JobDeliveryOutcome::Committed
            }
            Handled::Decided(Decision::NoOp(_)) => {
                panic!("a credit always changes the ledger")
            }
            Handled::Decided(Decision::Rejected(rejection)) => match rejection {},
            Handled::Recorded(_) => {
                step.observe(DurableSimObservation::Deduplicated(credit.call));
                JobDeliveryOutcome::Recorded
            }
        }
    }

    /// Run one direct credit on its subject. `None` leaves the caller without an answer, as the
    /// live host does when anything but a campaign quarantine stops the ledger.
    async fn credit(&self, direct: DirectCredit, step: Observed<'_, '_>) -> Option<LedgerReply> {
        let DirectCredit { credit, subject } = direct;
        let entity = self.entities.get(subject_id(subject));
        let reply = match credit_subject(&entity, credit).await {
            Ok(reply) => reply,
            Err(error) => {
                step.observe(DurableSimObservation::CreditStopped(StoppedCredit {
                    direct,
                    error: format!("{error:?}"),
                }));
                return None;
            }
        };
        match reply {
            LedgerReply::Applied(value) => step.observe(DurableSimObservation::Applied {
                call: credit.call,
                value,
            }),
            LedgerReply::Quarantined(cause) => step.observe(DurableSimObservation::Quarantined {
                call: credit.call,
                subject,
                cause,
            }),
            LedgerReply::Settled(_) => panic!("a credit does not read, got {reply:?}"),
        }
        Some(reply)
    }

    /// Run one production queue cycle at the authority time of the recovery.
    async fn drain_wakes(&self, subject: WakeSubject, step: Observed<'_, '_>) {
        let entity = self.entities.get(subject_id(subject));
        let now = PersistentTimestamp::from_unix_millis(C06_RECOVERED_AT_MS);
        let drain = self.wakes.drain(entity, subject, now).await;
        for wake in drain.woken {
            step.observe(DurableSimObservation::Woke { subject, wake });
        }
        step.observe(DurableSimObservation::WakesDrained(drain.drained));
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
        let runtime = Builder::new_current_thread().enable_time().build()?;
        let store = config.store.clone();
        let role = match &config.role {
            DurableSimRole::Origin => LedgerRole::Origin(Box::new(settle(
                &runtime,
                OriginHost::boot(store, endpoint),
            ))),
            DurableSimRole::Recipient { dedup, codec } => {
                let release = *codec.lock();
                LedgerRole::Recipient(Box::new(settle(
                    &runtime,
                    RecipientHost::boot(store, endpoint, *dedup, release),
                )))
            }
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
                        settle(runtime, commit_credit(&origin.entity, credit));
                        step.observe(DurableSimObservation::Committed(credit.call));
                    }
                    HostInput::Local(DurableSimInput::DrainJobs { recipient }) => {
                        origin.start_drain(runtime, recipient, node.relay_time());
                    }
                    HostInput::Local(DurableSimInput::ReadSettled { call, recipient }) => {
                        origin.read_settled(call, &recipient, node, step);
                    }
                    HostInput::Local(DurableSimInput::CallDirect { direct, recipient }) => {
                        origin.call_direct(direct, &recipient, node, step);
                    }
                    HostInput::Local(
                        refused @ (DurableSimInput::ReportLedger | DurableSimInput::DrainWakes(_)),
                    ) => panic!("only the recipient accepts {refused:?}"),
                    HostInput::Packet { datagram, .. } => origin.receive(&datagram, node, step),
                    HostInput::Tick(now) => origin.open.retain(|_, open| open.deadline > now),
                }
                origin.pump(runtime, node, step);
            }
            LedgerRole::Recipient(recipient) => match input {
                HostInput::Local(DurableSimInput::ReportLedger) => {
                    step.observe(DurableSimObservation::Ledger(recipient.report(runtime)));
                }
                HostInput::Local(DurableSimInput::DrainWakes(subject)) => {
                    // A cycle ends by itself, but its queue also waits for short timers.
                    runtime.block_on(recipient.drain_wakes(subject, step));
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
