//! Deterministic durable host: a real [`App`](crate::App) with the production outbox relay and
//! recipient deduplication, driven on a current-thread runtime that has no time and no I/O driver.
//!
//! A crash drops the host. Only the [`Store`] in its [`DurableSimConfig`] outlives it.

use core::convert::Infallible;
use core::future::Future;
use core::mem;
use core::num::{NonZeroU32, NonZeroU128};
use core::time::Duration;
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{
    Encode, JsonCodec, PendingBatch, RawEventStore, SchemaVersion, Store, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, yield_now};

use crate::application::{App, HostedAggregate, RunningApp};
use crate::domain::auth::{ReplayRefusal, ReplayWindow, RequestSequence};
use crate::durable::{
    ConfiguredStore, Decision, EntityError, EntityRef, Handled, IncompatibleEvent, MnesisOutbox,
    MnesisReminders, Namespace, OrdinaryCommandId, OutboxDelivery, Resolution, StoreConfig,
};
use crate::entity::EntityId;
use crate::ports::identity::{
    DeploymentId, NodeAid, OperationPermission, ProofSubject, ProtocolName, RequestBinding,
    TenantId,
};
use crate::ports::outbox::{
    CommandId, HostingEpoch, OutboxDispatch, OutboxDraft, OutboxPort, OutboxRelay,
    OutboxRelayConfig, OutboxRetryPolicy, OutboxTime, OutboxTransportPort, OwnedOutboxRoute,
    OwnedOutboxStamp, OwnedStreamScope, PublicationAck, PublicationConfirmation,
    PublicationOutcome, TerminalPoisonDisposition,
};
use crate::ports::reminder::{
    PersistentTimestamp, ReminderCycleReport, ReminderDeliveryOutcome, ReminderDeliveryPort,
    ReminderDispatch, ReminderDispatcher, ReminderDraft, ReminderItemFailure, ReminderPort,
    ReminderSchedule,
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
use super::durable_ledger::{
    CampaignCodec, CodecRelease, Credit, LedgerDecodeError, LedgerEvent, LedgerState, OriginLedger,
    RecipientLedger, Seed, SeedMark, Wake,
};
use super::law::{
    C06_CATCH_UP_POLICY, C06_FIRST_DUE_MS, C06_INTERVAL_MS, C06_RECOVERED_AT_MS, CallId,
    WakeSubject,
};

/// Scheduler passes of one host turn, as in the `durable_whitebox` simulation.
const TURN_YIELDS: usize = 32;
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
const REMINDER_ID: u32 = 1;
/// Newer than the schema that the runtime reads.
const FUTURE_SCHEMA: SchemaVersion =
    SchemaVersion::new(NonZeroU32::new(2).expect("nonzero schema version"));
/// Later than every retry deadline, so a read at this time sees each row that is not settled.
const BACKLOG_HORIZON: OutboxTime = OutboxTime::from_unix_millis(u64::MAX / 2);

/// Whether the recipient executes a delivery through its production deduplication (`OUT-05`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RecipientDedup {
    Token,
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

const fn subject_id(subject: WakeSubject) -> &'static str {
    match subject {
        WakeSubject::CorruptRecovered => "corrupt-recovered",
        WakeSubject::FutureSchemaQuarantined => "future-schema",
    }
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

/// Write the persisted state of both C-06 subjects, each with one periodic reminder.
///
/// The second event of [`WakeSubject::FutureSchemaQuarantined`] has a newer schema than the runtime
/// reads. No aggregate command can write one, so it is a raw append. Its payload is unreadable too, so
/// a runtime that decodes before it checks the schema reports the wrong cause.
pub(super) fn seed_subjects(store: Store<InMemoryStore>, host: &Endpoint) -> io::Result<()> {
    let runtime = Builder::new_current_thread().build()?;
    runtime.block_on(async {
        let namespace = ledger_namespace(sim_deployment(), RECIPIENT_FAMILY, host.node());
        let raw = store.clone();
        let app = App::new()
            .store(StoreConfig::new(store).codec(CampaignCodec::new(CodecRelease::Corrected)))
            .actor(RecipientLedger.namespace(namespace.clone()))
            .start()
            .await
            .expect("the seeding application starts");
        for (subject, mark) in [
            (WakeSubject::CorruptRecovered, SeedMark::Unreadable),
            (WakeSubject::FutureSchemaQuarantined, SeedMark::Plain),
        ] {
            let reminder = ReminderDraft::upsert(
                REMINDER_ID.to_be_bytes().as_slice(),
                ReminderSchedule::Periodic {
                    first: PersistentTimestamp::from_unix_millis(C06_FIRST_DUE_MS),
                    interval_ms: C06_INTERVAL_MS,
                    catch_up: C06_CATCH_UP_POLICY,
                },
                b"".as_slice(),
            )
            .expect("a valid periodic schedule");
            let seeded = app
                .entity::<RecipientLedger, _>(subject_id(subject))
                .handle_with_reminders(Seed(mark), &[reminder])
                .await
                .expect("the seeder commits the first event");
            assert!(
                matches!(seeded, Decision::Changed(_)),
                "a seed commits one event"
            );
        }

        let future = subject_id(WakeSubject::FutureSchemaQuarantined);
        let head = app
            .entity::<RecipientLedger, _>(future)
            .version()
            .await
            .expect("the seeder reads its stream head")
            .expect("the seeded stream has events");
        let payload = CampaignCodec::new(CodecRelease::Corrected)
            .encode(&LedgerEvent::Seeded(SeedMark::Unreadable))
            .expect("encode the future event");
        let envelope = pending_envelope(head.next().expect("a short stream"))
            .event_type("Seeded")
            .payload(payload)
            .schema_version(FUTURE_SCHEMA)
            .build()
            .expect("a valid future envelope");
        let _position = raw
            .raw()
            .append(
                &namespace.stream(&EntityId::new(future)),
                Some(head),
                PendingBatch::from_parts(&envelope, &[]),
            )
            .await
            .expect("the store appends after a guarded commit");
    });
    Ok(())
}

/// The recipient endpoint is resolved for each send, as discovery does for the production relay.
#[derive(Debug)]
pub(super) enum DurableSimInput {
    Commit(Credit),
    DrainOutbox {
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
    DrainReminders(WakeSubject),
}

/// One credit that the caller sends to a ledger without the outbox.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(super) struct DirectCredit {
    pub(super) credit: Credit,
    pub(super) subject: WakeSubject,
}

/// Why the runtime refused to replay a ledger.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum QuarantineCause {
    FutureSchema,
    Decode,
}

/// The signed reply of a ledger. A quarantine is an authoritative answer: nothing was applied.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum LedgerReply {
    Applied(u64),
    Settled(Option<u64>),
    Quarantined(QuarantineCause),
}

/// The claim that one reminder cycle committed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CommittedClaim {
    First,
    /// The claim of an earlier hosting epoch, taken over.
    Adopted,
}

/// How the delivery of one reminder cycle ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReminderSettlement {
    /// The ledger is quarantined; the claim stays open.
    Refused(QuarantineCause),
    /// The tick is consumed and another missed tick is still to be replayed.
    ConsumedBeforeReplay,
    Consumed,
}

/// What one production reminder cycle did with the one reminder of its subject.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct DrainedReminders {
    pub(super) subject: WakeSubject,
    /// `None` when the claim of this epoch was already committed, or nothing was due.
    pub(super) claim: Option<CommittedClaim>,
    /// `None` when nothing was due.
    pub(super) settlement: Option<ReminderSettlement>,
}

/// What one completed relay cycle left behind.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DrainedOutbox {
    pub(super) remaining: usize,
    pub(super) quarantined: usize,
    pub(super) dead_lettered: usize,
    pub(super) fenced: usize,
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
    OutboxDrained(DrainedOutbox),
    Quarantined {
        call: CallId,
        subject: WakeSubject,
        cause: QuarantineCause,
    },
    Answered {
        call: CallId,
        reply: LedgerReply,
    },
    Woke {
        subject: WakeSubject,
        wake: Wake,
    },
    RemindersDrained(DrainedReminders),
}

type Observed<'step, 'network> = &'step mut HostStep<'network, DurableSimObservation>;
type LedgerApp<Ledger, Codec> = RunningApp<
    (HostedAggregate<Ledger, InMemoryStore, Codec>, ()),
    ConfiguredStore<InMemoryStore, Codec>,
>;
type RecipientEntity = EntityRef<RecipientLedger, InMemoryStore, CampaignCodec>;
type RecipientError = EntityError<InMemoryStore, RecipientLedger, CampaignCodec, Infallible>;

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

/// The standard relay with a retry budget that the campaign cannot exhaust: the standard policy
/// quarantines a row at its fifth unresolved attempt, which a plan with five drains under a cut
/// reaches.
pub(super) fn relay_config() -> OutboxRelayConfig {
    let retry = OutboxRetryPolicy::new(
        NonZeroU32::new(64).expect("positive attempts"),
        Duration::from_millis(50),
        Duration::from_millis(200),
        TerminalPoisonDisposition::Quarantine,
    )
    .expect("ordered backoff bounds");
    OutboxRelayConfig::standard().with_retry(retry)
}

/// The durable route of every campaign credit: the one recipient ledger of `deployment`.
pub(super) fn recipient_scope(deployment: &DeploymentId) -> OwnedStreamScope {
    OwnedStreamScope::new(deployment.as_str(), RECIPIENT_FAMILY, LEDGER_ID.as_bytes())
}

/// Commit the credit and its outbox intent in one append.
///
/// The relay pages rows in token order, so the call chooses the command identity: a random one
/// would reorder a backlog between two runs of one seed. Bit 0 is reserved for reminders.
pub(super) async fn commit_credit<Backend: PolicyInbox + 'static>(
    entity: &EntityRef<OriginLedger, Backend>,
    credit: Credit,
    recipient: OwnedStreamScope,
) {
    let issued = entity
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
    let handled = entity
        .handle_with_id_and_outbox(command, &payload, credit, &[draft])
        .await
        .expect("the origin commits its intent");
    assert!(
        matches!(handled, Handled::Decided(Decision::Changed(_))),
        "a new command identity commits a new event"
    );
}

/// One relay cycle at `now`, and the calls whose rows it left unsettled.
pub(super) async fn drain_cycle<Backend, Transport>(
    relay: &OutboxRelay<MnesisOutbox<Backend>, Transport>,
    outbox: &MnesisOutbox<Backend>,
    origin: &OwnedStreamScope,
    epoch: HostingEpoch,
    now: OutboxTime,
) -> LedgerDrain
where
    Backend: PolicyInbox + Send + Sync + 'static,
    Transport: OutboxTransportPort,
{
    let report = relay
        .drain_origin(origin, epoch, now)
        .await
        .expect("the store loads the backlog");
    let backlog = outbox
        .load_actionable(origin, BACKLOG_HORIZON, None, PACKET_LIMIT)
        .await
        .expect("the store loads the backlog");
    assert!(
        backlog.next_cursor().is_none(),
        "the campaign backlog fits one page"
    );
    let pending = backlog
        .records()
        .iter()
        .map(|record| {
            serde_json::from_slice::<Credit>(record.intent().payload())
                .expect("the origin encoded this credit")
                .call
        })
        .collect::<Vec<_>>();
    LedgerDrain {
        drained: DrainedOutbox {
            remaining: pending.len(),
            quarantined: report.quarantined,
            dead_lettered: report.dead_lettered,
            fenced: report.fenced,
        },
        pending,
    }
}

/// What one relay cycle left behind, with the calls of its unsettled rows.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LedgerDrain {
    pub(super) drained: DrainedOutbox,
    pub(super) pending: Vec<CallId>,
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
    Direct(CallId),
}

struct OpenRequest {
    binding: RequestBinding,
    deadline: Duration,
    awaited: AwaitedReply,
}

struct OriginHost {
    _app: LedgerApp<OriginLedger, JsonCodec>,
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
            .actor(OriginLedger.namespace(ledger_namespace(
                sim_deployment(),
                ORIGIN_FAMILY,
                endpoint.node(),
            )))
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
        let relay = OutboxRelay::new(
            Arc::clone(&outbox),
            Arc::new(SimOutboxTransport { outbound: sender }),
            relay_config(),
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

    async fn commit(&self, credit: Credit) {
        commit_credit(&self.entity, credit, recipient_scope(&sim_deployment())).await;
    }

    fn start_drain(&mut self, runtime: &Runtime, recipient: Endpoint, now: OutboxTime) {
        assert!(self.drain.is_none(), "one relay cycle runs at a time");
        let relay = self.relay.clone();
        let outbox = Arc::clone(&self.outbox);
        let origin = self.entity.outbox_scope();
        let epoch = self.epoch;
        let cycle = runtime.spawn(async move {
            drain_cycle(&relay, &outbox, &origin, epoch, now)
                .await
                .drained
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
    Credit(DirectCredit),
}

/// Production [`ReminderDeliveryPort`] seam: each claimed tick is one command on the ledger.
struct LedgerReminderDelivery {
    entity: RecipientEntity,
    woken: Mutex<Vec<Wake>>,
}

impl ReminderDeliveryPort for LedgerReminderDelivery {
    type Error = RecipientError;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, RecipientError> {
        let reminder = dispatch
            .key()
            .id()
            .try_into()
            .map(u32::from_be_bytes)
            .expect("the seeder wrote a four-byte reminder identity");
        let wake = Wake {
            reminder,
            due: dispatch.due().unix_millis(),
        };
        match self.entity.deliver_reminder(dispatch, wake).await? {
            Handled::Decided(Decision::Changed(_)) => {
                self.woken.lock().push(wake);
                Ok(ReminderDeliveryOutcome::Consumed)
            }
            Handled::Decided(Decision::NoOp(_)) => panic!("a wake always changes the ledger"),
            Handled::Decided(Decision::Rejected(rejection)) => match rejection {},
            Handled::Recorded(_) => Ok(ReminderDeliveryOutcome::AlreadyConsumed),
        }
    }
}

/// The cause of a quarantine. The in-memory store has no other way to stop a ledger.
fn quarantine_cause(error: &RecipientError) -> QuarantineCause {
    let EntityError::Store(resolution) = error else {
        panic!("only a quarantine stops the ledger, got {error:?}");
    };
    let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
        panic!("only a quarantine stops the ledger, got {error:?}");
    };
    match quarantine.cause() {
        IncompatibleEvent::FutureSchema => QuarantineCause::FutureSchema,
        IncompatibleEvent::Decode(LedgerDecodeError::UnreadableSeed) => QuarantineCause::Decode,
        other => panic!("the campaign seeds no such event: {other:?}"),
    }
}

type LedgerReminderReport =
    ReminderCycleReport<<MnesisReminders<InMemoryStore> as ReminderPort>::Error, RecipientError>;

fn committed_claim(report: &LedgerReminderReport) -> Option<CommittedClaim> {
    match (report.claimed, report.adopted) {
        (0, 0) => None,
        (1, 0) => Some(CommittedClaim::First),
        (0, 1) => Some(CommittedClaim::Adopted),
        _ => panic!("one reminder commits at most one claim: {report:?}"),
    }
}

/// The host is the only writer of its reminders, so each due tick is consumed or refused.
fn reminder_settlement(report: &LedgerReminderReport) -> Option<ReminderSettlement> {
    let ReminderCycleReport {
        rejected: 0,
        deduplicated: 0,
        deferred: 0,
        fenced: 0,
        superseded: 0,
        contended: 0,
        consumed,
        uncertain,
        replay_pending,
        failures,
        ..
    } = report
    else {
        panic!("nothing competes for the reminder: {report:?}");
    };
    match (consumed, uncertain, replay_pending, failures.as_slice()) {
        (0, 0, 0, []) => None,
        (1, 0, 0, []) => Some(ReminderSettlement::Consumed),
        (1, 0, 1, []) => Some(ReminderSettlement::ConsumedBeforeReplay),
        (0, 1, 0, [ReminderItemFailure::DeliveryFailed { cause, .. }]) => {
            Some(ReminderSettlement::Refused(quarantine_cause(cause)))
        }
        _ => panic!("one reminder settles at most one delivery: {report:?}"),
    }
}

struct RecipientHost {
    app: LedgerApp<RecipientLedger, CampaignCodec>,
    entity: RecipientEntity,
    dedup: RecipientDedup,
    replay: ReplayWindow,
}

impl RecipientHost {
    async fn boot(
        store: Store<InMemoryStore>,
        endpoint: &Endpoint,
        dedup: RecipientDedup,
        codec: CampaignCodec,
    ) -> Self {
        let app = App::new()
            .store(StoreConfig::new(store).codec(codec))
            .actor(RecipientLedger.namespace(ledger_namespace(
                sim_deployment(),
                RECIPIENT_FAMILY,
                endpoint.node(),
            )))
            .start()
            .await
            .expect("the recipient application starts");
        let entity = app.entity::<RecipientLedger, _>(LEDGER_ID);
        Self {
            app,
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
                let value = self.report(runtime).settled.get(&call).copied();
                node.send_reply(from, &binding, &LedgerReply::Settled(value), step);
            }
            LedgerRequest::Credit(direct) => {
                let reply = settle(runtime, self.credit(direct, step));
                node.send_reply(from, &binding, &reply, step);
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

    /// Run one direct credit on its subject. The refusal comes from the entity, not from admission.
    async fn credit(
        &self,
        DirectCredit { credit, subject }: DirectCredit,
        step: Observed<'_, '_>,
    ) -> LedgerReply {
        let entity = self.app.entity::<RecipientLedger, _>(subject_id(subject));
        match entity.handle(credit).await {
            Ok(Decision::Changed(state)) => {
                let value = state.settled[&credit.call];
                step.observe(DurableSimObservation::Applied {
                    call: credit.call,
                    value,
                });
                LedgerReply::Applied(value)
            }
            Ok(Decision::NoOp(_)) => panic!("a credit always changes the ledger"),
            Ok(Decision::Rejected(rejection)) => match rejection {},
            Err(error) => {
                let cause = quarantine_cause(&error);
                step.observe(DurableSimObservation::Quarantined {
                    call: credit.call,
                    subject,
                    cause,
                });
                LedgerReply::Quarantined(cause)
            }
        }
    }

    /// Run one production reminder cycle at the authority time of the recovery.
    async fn drain_reminders(&self, subject: WakeSubject, step: Observed<'_, '_>) {
        let entity = self.app.entity::<RecipientLedger, _>(subject_id(subject));
        // A cold ledger only defers a delivery. A quarantined one keeps the writer that it claimed.
        let epoch = match entity.activate().await {
            Ok(epoch) => epoch,
            Err(error) => {
                let _cause = quarantine_cause(&error);
                entity
                    .hosting_epoch()
                    .await
                    .expect("the ledger reports its epoch")
                    .expect("a quarantined ledger keeps its writer")
            }
        };
        let scope = entity.reminder_scope();
        let delivery = Arc::new(LedgerReminderDelivery {
            entity,
            woken: Mutex::default(),
        });
        let reminders: MnesisReminders<InMemoryStore> =
            self.app.reminders_for::<RecipientLedger, _>();
        let report = ReminderDispatcher::standard(Arc::new(reminders), Arc::clone(&delivery))
            .drain_scope(
                &scope,
                epoch,
                PersistentTimestamp::from_unix_millis(C06_RECOVERED_AT_MS),
            )
            .await
            .expect("the in-memory store loads the reminders");
        let woken = mem::take(&mut *delivery.woken.lock());
        for wake in woken {
            step.observe(DurableSimObservation::Woke { subject, wake });
        }
        step.observe(DurableSimObservation::RemindersDrained(DrainedReminders {
            subject,
            claim: committed_claim(&report),
            settlement: reminder_settlement(&report),
        }));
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
        let role = match &config.role {
            DurableSimRole::Origin => LedgerRole::Origin(Box::new(settle(
                &runtime,
                OriginHost::boot(store, endpoint),
            ))),
            DurableSimRole::Recipient { dedup, codec } => {
                let codec = CampaignCodec::new(*codec.lock());
                LedgerRole::Recipient(Box::new(settle(
                    &runtime,
                    RecipientHost::boot(store, endpoint, *dedup, codec),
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
                        settle(runtime, origin.commit(credit));
                        step.observe(DurableSimObservation::Committed(credit.call));
                    }
                    HostInput::Local(DurableSimInput::DrainOutbox { recipient }) => {
                        origin.start_drain(runtime, recipient, node.relay_time());
                    }
                    HostInput::Local(DurableSimInput::ReadSettled { call, recipient }) => {
                        origin.read_settled(call, &recipient, node, step);
                    }
                    HostInput::Local(DurableSimInput::CallDirect { direct, recipient }) => {
                        origin.call_direct(direct, &recipient, node, step);
                    }
                    HostInput::Local(
                        refused @ (DurableSimInput::ReportLedger
                        | DurableSimInput::DrainReminders(_)),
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
                HostInput::Local(DurableSimInput::DrainReminders(subject)) => {
                    settle(runtime, recipient.drain_reminders(subject, step));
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
