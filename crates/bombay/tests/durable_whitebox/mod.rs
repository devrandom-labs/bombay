use core::cell::Cell;
use core::convert::Infallible;
use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::Deref;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use mnesis::{Aggregate, AggregateState, DomainEvent, KernelError, Message, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, Recording,
};
use mnesis_store::{
    AppendError, Decode, Encode, Payload, PendingBatch, PendingEnvelope, PersistedEnvelope,
    RawEventStore, SchemaVersion, Store, StreamKey, pending_envelope,
};
use tokio::runtime::Handle as RuntimeHandle;
use tokio::sync::oneshot;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout};

use crate::application::{App, RunningApp};
use crate::entity::durable::{
    Answer, DurableCall, DurableEntity, DurablePanic, DurablePort, InterruptedBy, Interruption,
    Progress, SessionUpdate, sealed,
};
use crate::entity::{
    DirectoryConfig, DrainStage, Entities, EntityCapacity, EntityDefinition, EntityHost, EntityId,
    EntityRef, EntityShutdown, FamilyRetirement, HostIdentity, InstalledEntityFamily,
    RetirementMode,
};
use crate::interface::ExternalTarget;
use crate::local::reply::{ApplicationCallResult, Reply};

use super::replay::{ReplayError, lookup, read, replay};
use super::{IncompatibleEvent, Quarantine, SharedError};

pub(crate) mod cluster;
mod clustered_aggregate;
pub(crate) mod native;
mod projection_election;
#[path = "../scripted_store/mod.rs"]
mod scripted_store;
mod sharding;
mod simulation;
mod state_transactions;

const DEADLINE: Duration = Duration::from_secs(5);
const KEY: CommandKey = CommandKey {
    id: [1; 32],
    fingerprint: [2; 32],
};

#[derive(Debug)]
pub(crate) struct Increment;

impl Message for Increment {}

impl DomainEvent for Increment {
    fn name(&self) -> &'static str {
        "increment"
    }
}

#[derive(Debug, thiserror::Error)]
#[error("malformed event")]
pub(crate) struct Malformed;

pub(crate) struct Codec(Increment);

impl Encode<Increment> for Codec {
    type Error = Infallible;

    fn encode(&self, _: &Increment) -> Result<Bytes, Self::Error> {
        Ok(Bytes::from_static(b"1"))
    }
}

impl Decode<Increment> for Codec {
    type Output<'event> = &'event Increment;
    type Error = Malformed;

    fn decode<'event>(
        &'event self,
        event: &'event PersistedEnvelope,
    ) -> Result<Self::Output<'event>, Self::Error> {
        if event.payload() == b"1" {
            Ok(&self.0)
        } else {
            Err(Malformed)
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Counter(pub(crate) u32);

thread_local! {
    static APPLY_PANIC: Cell<Option<()>> = const { Cell::new(None) };
    static CACHE_DROP_PANIC: Cell<Option<u32>> = const { Cell::new(None) };
}

impl Drop for Counter {
    fn drop(&mut self) {
        CACHE_DROP_PANIC.with(|armed| {
            if armed.get() == Some(self.0) {
                armed.set(None);
                panic!("cached aggregate disposal");
            }
        });
    }
}

impl AggregateState for Counter {
    type Event = Increment;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, _: &Increment) -> Self {
        APPLY_PANIC.with(|armed| assert!(armed.take().is_none(), "actual aggregate apply"));
        Self(self.0 + 1)
    }
}

struct Family;

impl Aggregate for Family {
    type State = Counter;
    type Id = String;
    type Error = Infallible;
}

/// The same aggregate, refusing to replay more than one event.
struct SingleEvent;

impl Aggregate for SingleEvent {
    type State = Counter;
    type Id = String;
    type Error = Infallible;

    const MAX_REHYDRATION_EVENTS: NonZeroUsize = NonZeroUsize::MIN;
}

pub(crate) struct Gate {
    calls: AtomicUsize,
    arrived: Semaphore,
    release: Semaphore,
}

impl Gate {
    pub(crate) fn closed() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            arrived: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    async fn wait(&self) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.arrived.add_permits(1);
        self.release
            .acquire()
            .await
            .expect("gate is open for releases")
            .forget();
    }

    pub(crate) async fn entered(&self, calls: u32) {
        timeout(DEADLINE, self.arrived.acquire_many(calls))
            .await
            .expect("operation entered its gate")
            .expect("arrival gate is open")
            .forget();
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::Relaxed)
    }
}

struct ScanStore {
    store: Store<InMemoryStore>,
    scans: Arc<Gate>,
}

impl RawEventStore for ScanStore {
    type Error = InMemoryStoreError;
    type Stream = <InMemoryStore as RawEventStore>::Stream;
    type AllStream = <InMemoryStore as RawEventStore>::AllStream;
    type AllPosition = InMemoryAllPos;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.store.append(id, expected_version, batch).await
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        self.scans.wait().await;
        self.store.read_stream(id, from).await
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        self.store.read_all(from).await
    }
}

#[derive(Clone)]
pub(crate) struct Port {
    inbox: Store<InMemoryStore>,
    history: Store<ScanStore>,
    writes: Arc<Gate>,
}

#[derive(Debug)]
pub(crate) enum Probe {
    Write(Vec<u8>),
    WriteAndDrain(Vec<u8>),
    Recover,
    Scan,
    Panic(PanicAt),
    Orphan { reply: Vec<u8>, disposal: Disposal },
}

#[derive(Debug)]
pub(crate) struct Disposal {
    arrived: Option<oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

impl Drop for Disposal {
    fn drop(&mut self) {
        if let Some(arrived) = self.arrived.take() {
            let _notified = arrived.send(());
            tokio::task::block_in_place(|| {
                let _released = self.release.recv_timeout(DEADLINE);
            });
        }
    }
}

pub(crate) struct ProbeSession {
    id: String,
    disposal: Option<Disposal>,
}

#[derive(Debug)]
pub(crate) enum PanicAt {
    BeforeSubmission,
    Submission,
    AfterCommit,
}

pub(crate) enum ScanFailure {
    NotApplied,
    Read,
    Quarantined(Quarantine<IncompatibleEvent<SharedError>>),
}

pub(crate) enum Outcome {
    Committed(CommandReceipt<InMemoryAllPos>),
    Lookup(CommandLookup<InMemoryAllPos>),
    Replayed(Result<u32, ScanFailure>),
}

impl Port {
    fn new(scans: Arc<Gate>, writes: Arc<Gate>) -> Self {
        let inbox = InMemoryStore::new().into_store();
        Self {
            history: ScanStore {
                store: inbox.clone(),
                scans,
            }
            .into_store(),
            inbox,
            writes,
        }
    }

    async fn claim(&self, stream: &StreamKey) {
        let result = self
            .inbox
            .raw()
            .transfer_authority(stream, None)
            .await
            .expect("claim");
        assert_eq!(
            result,
            AuthorityChange::Advanced(core::num::NonZeroU64::MIN)
        );
    }

    // The 0.6 inbox stays in the fixture. It exercises native task and reply
    // custody but supplies no retention-policy claim.
    async fn commit(
        &self,
        stream: &StreamKey,
        event: Bytes,
        reply: Bytes,
    ) -> CommandReceipt<InMemoryAllPos> {
        let committed = Prepared::new(stream.clone(), event, reply)
            .submit(&self.inbox)
            .await
            .expect("fixture write");
        let CommandCommit::Committed(receipt) = committed else {
            panic!("fixture write must commit exactly once");
        };
        receipt
    }

    async fn write(
        &self,
        stream: StreamKey,
        reply: Vec<u8>,
        progress: &mut Progress<Outcome>,
    ) -> Outcome {
        self.writes.wait().await;
        let prepared = Prepared::new(stream, Bytes::from_static(b"1"), Bytes::from(reply));
        progress.submitted();
        let submitted = prepared.submit(&self.inbox).await;
        let CommandCommit::Committed(receipt) = submitted.expect("fixture write") else {
            panic!("the live writer fixture must commit exactly once");
        };
        Outcome::Committed(receipt)
    }
}

struct Prepared {
    stream: StreamKey,
    epoch: core::num::NonZeroU64,
    expected: Option<Version>,
    event: mnesis_store::PendingEnvelope,
    recording: Recording,
}

impl Prepared {
    fn new(stream: StreamKey, event: Bytes, reply: Bytes) -> Self {
        Self {
            stream,
            epoch: core::num::NonZeroU64::MIN,
            expected: None,
            event: pending_envelope(Version::INITIAL)
                .event_type("increment")
                .payload(event)
                .build()
                .expect("bounded test event"),
            recording: Recording::Record {
                key: KEY,
                outcome: CommandOutcome {
                    schema: SchemaVersion::INITIAL,
                    payload: Payload::from_bytes(reply).expect("bounded reply"),
                },
            },
        }
    }

    async fn submit(
        self,
        inbox: &Store<InMemoryStore>,
    ) -> Result<CommandCommit<InMemoryAllPos>, AppendError<InMemoryStoreError>> {
        inbox
            .raw()
            .commit_command(
                &self.stream,
                CommandWrite {
                    epoch: self.epoch,
                    expected: self.expected,
                    events: Some(PendingBatch::of(&self.event)),
                    recording: self.recording,
                },
            )
            .await
    }
}

impl sealed::Sealed for Port {}

impl DurablePort for Port {
    type Id = String;
    type Request = Probe;
    type Outcome = Outcome;
    type Session = ProbeSession;

    fn open(&self, id: EntityId<String>) -> ProbeSession {
        ProbeSession {
            id: id.into_inner(),
            disposal: None,
        }
    }

    async fn execute(
        &self,
        mut session: ProbeSession,
        request: Probe,
        progress: &mut Progress<Outcome>,
    ) -> SessionUpdate<ProbeSession> {
        let stream = StreamKey::from_slice(session.id.as_bytes());
        let outcome = match request {
            Probe::WriteAndDrain(reply) => {
                let outcome = self.write(stream, reply, progress).await;
                progress.settle(outcome);
                return SessionUpdate::Drain;
            }
            Probe::Write(reply) => self.write(stream, reply, progress).await,
            Probe::Orphan { reply, disposal } => {
                session.disposal = Some(disposal);
                self.write(stream, reply, progress).await
            }
            Probe::Recover => {
                Outcome::Lookup(lookup(&self.inbox, &stream, KEY).await.expect("point read"))
            }
            Probe::Scan => {
                let replayed = replay::<_, Family, _>(
                    &self.history,
                    &Codec(Increment),
                    session.id.clone(),
                    &stream,
                    &progress.scans,
                )
                .await;
                Outcome::Replayed(
                    replayed
                        .map(|root| root.state().expect("hydrated state").0)
                        .map_err(|failure| match failure {
                            ReplayError::NotApplied(_) => ScanFailure::NotApplied,
                            ReplayError::Read { .. } => ScanFailure::Read,
                            ReplayError::Quarantined(evidence) => {
                                ScanFailure::Quarantined(evidence)
                            }
                        }),
                )
            }
            Probe::Panic(PanicAt::BeforeSubmission) => panic!("before submission"),
            Probe::Panic(PanicAt::Submission) => {
                progress.submitted();
                panic!("during submission");
            }
            Probe::Panic(PanicAt::AfterCommit) => {
                progress.submitted();
                let receipt = self
                    .commit(&stream, Bytes::from_static(b"1"), Bytes::new())
                    .await;
                progress.settle(Outcome::Committed(receipt));
                panic!("after commit");
            }
        };
        progress.settle(outcome);
        SessionUpdate::Resume(session)
    }
}

/// Calls one native Entity from a test caller application through the public
/// [`RunningApp::call_to`] door.
pub(crate) trait CallEntity: ExternalTarget + Sync + Sized {
    fn call<'call, Value, Build>(
        &'call self,
        application: &'call RunningApp,
        build: Build,
    ) -> impl Future<Output = ApplicationCallResult<Value, Build, Self::Error>> + Send + 'call
    where
        Value: Send + 'call,
        Build: FnOnce(Reply<Value>) -> Self::Message + Send + 'call,
    {
        application.call_to(self, build)
    }
}

impl<D: EntityDefinition> CallEntity for EntityRef<D> {}

/// One durable family installed on the native Entity host beside its test callers.
pub(crate) struct Live<D: EntityDefinition> {
    callers: Arc<RunningApp>,
    family: InstalledEntityFamily<D>,
}

impl<D: EntityDefinition> Live<D> {
    /// Install `definition` with the default directory and the standard capacity.
    pub(crate) async fn start(definition: D) -> Self {
        Self::start_family(
            definition,
            DirectoryConfig::default(),
            EntityCapacity::standard(),
            None,
        )
        .await
    }

    /// Install `definition` on a host that may carry one authenticated identity.
    pub(crate) async fn start_family(
        definition: D,
        directory: DirectoryConfig,
        capacity: EntityCapacity,
        identity: Option<HostIdentity>,
    ) -> Self {
        let callers = App::begin()
            .open()
            .await
            .expect("the caller application starts");
        let callers = callers
            .ready()
            .await
            .expect("the caller application starts");
        let host = callers.host();
        let family = InstalledEntityFamily::install(
            definition,
            directory,
            capacity,
            Arc::clone(&host.spaces),
            &EntityHost {
                allocations: host.allocations.clone(),
                executor: RuntimeHandle::current(),
                mailbox_capacity: host.mailbox_capacity,
                identity: identity.map(Arc::new),
            },
        );
        Self {
            callers: Arc::new(callers),
            family,
        }
    }

    pub(crate) fn family(&self) -> Entities<D> {
        self.family.entities()
    }

    /// Share the caller application with one spawned task.
    pub(crate) fn caller(&self) -> Arc<RunningApp> {
        Arc::clone(&self.callers)
    }

    /// Retire the family, then shut the caller application down once every
    /// spawned caller released it.
    pub(crate) async fn retire(self) -> FamilyRetirement<D::Id> {
        let retired = self.family.retire(Instant::now() + DEADLINE).await;
        let callers =
            Arc::into_inner(self.callers).expect("every spawned caller released the application");
        let shutdown = callers.shutdown().await;
        assert!(
            shutdown.is_ok(),
            "the caller application owns no actor and shuts down cleanly"
        );
        retired
    }

    /// Retire like [`Self::retire`] and require a panic-free family disposal.
    pub(crate) async fn shut_down(self) {
        let retired = self.retire().await;
        assert!(
            retired.disposal_failure().is_none(),
            "the family disposes without a panic"
        );
    }
}

impl<D: EntityDefinition> Deref for Live<D> {
    type Target = RunningApp;

    fn deref(&self) -> &RunningApp {
        &self.callers
    }
}

#[tokio::test]
async fn forced_retirement_keeps_a_live_reply_and_returns_the_next_unstarted_request() {
    let writes = Gate::closed();
    let port = Port::new(Gate::closed(), Arc::clone(&writes));
    let stream = StreamKey::from_slice(b"counter");
    port.claim(&stream).await;
    let one = NonZeroUsize::MIN;
    let capacity = EntityCapacity::new(one, one).expect("one resident and one job");
    let definition = DurableEntity::new(port).losing_fence();
    timeout(DEADLINE, async move {
        let live = Live::start_family(definition, DirectoryConfig::default(), capacity, None).await;
        let counter = live.family().entity("counter".into());
        let client = live.caller();
        let original = counter.clone();
        let answer = tokio::spawn(async move {
            original.call(&client, |reply| DurableCall::new(Probe::Write(vec![41]), reply)).await
                .expect("first call answers after retirement")
        });
        writes.entered(1).await;
        let retirement = live.family().retire_entity(&"counter".into()).await.expect("force retirement");
        assert!(matches!(retirement, RetirementMode::Forced(failed) if failed.stage == DrainStage::FenceAcknowledgement));
        assert!(!answer.is_finished(), "the backend still owns the unresolved write");
        let second = vec![99_u8];
        let allocation = second.as_ptr();
        let busy = counter.call(&live, |reply| DurableCall::new(Probe::Write(second), reply)).await
            .expect("the replacement answers");
        let Answer::Busy(Probe::Write(returned)) = busy else {
            panic!("saturated work returns its untouched request");
        };
        assert_eq!(returned, [99]);
        assert_eq!(returned.as_ptr(), allocation);
        assert_eq!(writes.calls(), 1);
        writes.release.add_permits(1);
        let Answer::Outcome(Outcome::Committed(original)) = answer.await.expect("writer joined") else {
            panic!("the original caller owns the commit");
        };
        let recovered = counter.call(&live, |reply| DurableCall::new(Probe::Recover, reply)).await
            .expect("cold lookup after the old write");
        let Answer::Outcome(Outcome::Lookup(CommandLookup::Recorded(record))) = recovered else {
            panic!("the original reply is recoverable");
        };
        assert_eq!(record.receipt, original);
        assert_eq!(record.outcome.payload.as_slice(), &[41]);
        live.shut_down().await;
    }).await.expect("forced retirement and reply both settle");
}

#[tokio::test]
async fn family_shutdown_retires_before_joining_the_held_write() {
    let writes = Gate::closed();
    let port = Port::new(Gate::closed(), Arc::clone(&writes));
    let stream = StreamKey::from_slice(b"counter");
    port.claim(&stream).await;
    let (observed, mut retired) = mpsc::channel(1);
    let definition = DurableEntity::new(port)
        .losing_fence()
        .observe_retirement(observed);
    timeout(DEADLINE, async move {
        let live = Live::start(definition).await;
        let family = live.family();
        let counter = family.entity("counter".into());
        let client = live.caller();
        let answer = tokio::spawn(async move {
            counter
                .call(&client, |reply| {
                    DurableCall::new(Probe::Write(vec![43]), reply)
                })
                .await
                .expect("the original call answers")
        });
        writes.entered(1).await;
        let shutdown = tokio::spawn(async move { family.shutdown_for_test().await });
        let retirement = retired
            .recv()
            .await
            .expect("actor retires with backend still held");
        assert!(
            retirement.is_ok(),
            "the cancelled actor task joins while its backend write is held"
        );
        assert!(!shutdown.is_finished(), "the family still owns the write");
        assert!(!answer.is_finished(), "the caller still awaits a result");
        writes.release.add_permits(1);
        let response = answer.await.expect("caller joins");
        assert!(
            matches!(response, Answer::Outcome(Outcome::Committed(receipt))
            if receipt.version == Some(Version::INITIAL) && receipt.position.is_some())
        );
        let completion = shutdown.await.expect("closed family joins");
        assert!(matches!(
            completion,
            EntityShutdown::Settled { represented: 1, .. }
        ));
        let already_shut_down = live.retire().await;
        assert!(matches!(
            already_shut_down.shutdown(),
            EntityShutdown::AlreadyClaimed
        ));
    })
    .await
    .expect("family shutdown and detached write settle");
}

fn persisted(version: u64, payload: &'static [u8], schema: SchemaVersion) -> PendingEnvelope {
    pending_envelope(Version::new(version).expect("positive fixture version"))
        .event_type("increment")
        .payload(Bytes::from_static(payload))
        .schema_version(schema)
        .metadata(Bytes::from_static(b"original metadata"))
        .build()
        .expect("bounded fixture event")
}

async fn history(store: &Store<InMemoryStore>, stream: &StreamKey, events: &[PendingEnvelope]) {
    let (first, rest) = events.split_first().expect("nonempty fixture history");
    let _position = store
        .append(stream, None, PendingBatch::from_parts(first, rest))
        .await
        .expect("persist fixture history");
}

#[tokio::test]
async fn replay_quarantines_a_future_schema_an_undecodable_payload_and_a_kernel_refusal() {
    let store = InMemoryStore::new().into_store();
    let codec = Codec(Increment);
    let future_schema = SchemaVersion::new(NonZeroU32::new(2).expect("schema 2"));
    let future = StreamKey::from_slice(b"future");
    history(&store, &future, &[persisted(1, b"1", future_schema)]).await;
    let undecodable = StreamKey::from_slice(b"undecodable");
    history(
        &store,
        &undecodable,
        &[persisted(1, b"bad", SchemaVersion::INITIAL)],
    )
    .await;
    let long = StreamKey::from_slice(b"long");
    let events = [
        persisted(1, b"1", SchemaVersion::INITIAL),
        persisted(2, b"1", SchemaVersion::INITIAL),
    ];
    history(&store, &long, &events).await;

    let Err(ReplayError::Quarantined(evidence)) =
        read::<_, Family, _>(&store, &codec, "future".into(), &future).await
    else {
        panic!("an event written by a newer schema stops replay");
    };
    assert!(matches!(evidence.cause(), IncompatibleEvent::FutureSchema));
    assert_eq!(evidence.original().version(), Version::INITIAL);
    assert_eq!(evidence.original().schema_version_value(), future_schema);
    assert_eq!(evidence.original().event_type(), "increment");
    assert_eq!(evidence.original().payload(), b"1");
    assert_eq!(
        evidence.original().metadata(),
        Some(&b"original metadata"[..])
    );

    let Err(ReplayError::Quarantined(evidence)) =
        read::<_, Family, _>(&store, &codec, "undecodable".into(), &undecodable).await
    else {
        panic!("an undecodable payload stops replay");
    };
    assert!(matches!(
        evidence.cause(),
        IncompatibleEvent::Decode(cause) if cause.is::<Malformed>()
    ));
    assert_eq!(evidence.original().version(), Version::INITIAL);
    assert_eq!(evidence.original().payload(), b"bad");

    let Ok(root) = read::<_, Family, _>(&store, &codec, "long".into(), &long).await else {
        panic!("the unbounded aggregate replays both events");
    };
    assert_eq!(root.version(), Version::new(2));
    assert_eq!(root.state().expect("replayed state"), &Counter(2));
    let Err(ReplayError::Quarantined(evidence)) =
        read::<_, SingleEvent, _>(&store, &codec, "long".into(), &long).await
    else {
        panic!("the aggregate kernel refuses the second event");
    };
    assert!(matches!(
        evidence.cause(),
        IncompatibleEvent::Replay(KernelError::RehydrationLimitExceeded { max: 1 })
    ));
    assert_eq!(
        evidence.original().version(),
        Version::new(2).expect("second event")
    );
}

#[tokio::test]
async fn cold_receipt_recovery_bypasses_two_held_replays_and_corrupt_history() {
    let scans = Gate::closed();
    let writes = Gate::closed();
    let port = Port::new(Arc::clone(&scans), Arc::clone(&writes));
    let stream = StreamKey::from_slice(b"corrupt");
    port.claim(&stream).await;
    let receipt = port
        .commit(
            &stream,
            Bytes::from_static(b"bad"),
            Bytes::from_static(b"original"),
        )
        .await;
    for id in [b"first".as_slice(), b"second", b"third"] {
        let stream = StreamKey::from_slice(id);
        port.claim(&stream).await;
        let committed = port
            .commit(&stream, Bytes::from_static(b"1"), Bytes::new())
            .await;
        assert_eq!(committed.version, Some(Version::INITIAL));
    }
    let family = timeout(DEADLINE, async move {
        let live = Live::start(DurableEntity::new(port)).await;
        let counters = live.family();
        let mut pending = Vec::new();
        for id in ["first", "second", "third"] {
            let counter = counters.entity(id.into());
            let caller = live.caller();
            pending.push(tokio::spawn(async move {
                counter
                    .call(&caller, |reply| DurableCall::new(Probe::Scan, reply))
                    .await
                    .expect("healthy replay answers")
            }));
        }
        scans.entered(2).await;
        let affected = counters.entity("corrupt".into());
        let original = affected
            .call(&live, |reply| DurableCall::new(Probe::Recover, reply))
            .await
            .expect("cold recovery bypasses replay permits");
        let Answer::Outcome(Outcome::Lookup(CommandLookup::Recorded(record))) = original else {
            panic!("recovery keeps the original stored receipt");
        };
        assert_eq!(record.receipt, receipt);
        assert_eq!(record.outcome.payload.as_slice(), b"original");
        assert_eq!(
            scans.calls(),
            2,
            "the third replay must still be queued for its permit"
        );
        scans.release.add_permits(1);
        scans.entered(1).await;
        scans.release.add_permits(2);
        for answer in pending {
            let answer = answer.await.expect("replay caller joins");
            assert!(matches!(answer, Answer::Outcome(Outcome::Replayed(Ok(1)))));
        }
        scans.release.add_permits(1);
        let corrupt = affected
            .call(&live, |reply| DurableCall::new(Probe::Scan, reply))
            .await
            .expect("quarantine answers");
        let Answer::Outcome(Outcome::Replayed(Err(ScanFailure::Quarantined(evidence)))) = corrupt
        else {
            panic!("no aggregate root may escape an incompatible replay");
        };
        assert!(matches!(
            evidence.cause(),
            IncompatibleEvent::Decode(cause) if cause.is::<Malformed>()
        ));
        assert_eq!(evidence.original().payload(), b"bad");
        assert_eq!(evidence.original().version(), Version::INITIAL);
        assert_eq!(evidence.original().schema_version(), 1);
        assert_eq!(writes.calls(), 0, "a scan or recovery never writes");
        live.retire().await
    })
    .await
    .expect("lookup and all scans settle");
    assert_eq!(family.metrics().peak_hydrations, 2);
    assert_eq!(family.metrics().hydration_failures, 1);
}

#[tokio::test]
async fn drain_returns_an_admitted_request_ahead_of_the_fence() {
    let writes = Gate::closed();
    let port = Port::new(Gate::closed(), Arc::clone(&writes));
    let stream = StreamKey::from_slice(b"counter");
    port.claim(&stream).await;
    timeout(DEADLINE, async move {
        let live = Live::start(DurableEntity::new(port)).await;
        let counter = live.family().entity("counter".into());
        let client = live.caller();
        let original = counter.clone();
        let first = tokio::spawn(async move {
            original
                .call(&client, |reply| {
                    DurableCall::new(Probe::WriteAndDrain(vec![17]), reply)
                })
                .await
                .expect("first call answers")
        });
        writes.entered(1).await;
        let (reply, queued) = crate::local::reply::correlate();
        let second = vec![29_u8];
        let allocation = second.as_ptr();
        let admission = counter
            .admit_from(
                crate::MailAddr(301),
                DurableCall::new(Probe::Write(second), reply),
            )
            .await;
        assert!(
            admission.is_ok(),
            "the second request precedes the drain fence"
        );
        writes.release.add_permits(1);
        let first = first.await.expect("the original call joins");
        assert!(matches!(first, Answer::Outcome(Outcome::Committed(_))));
        let returned = queued
            .answer::<Infallible>()
            .await
            .expect("the queued call answers");
        let Answer::Busy(Probe::Write(returned)) = returned else {
            panic!("draining preserves the unstarted request");
        };
        assert_eq!(returned, [29]);
        assert_eq!(returned.as_ptr(), allocation);
        assert_eq!(writes.calls(), 1);
        live.shut_down().await;
    })
    .await
    .expect("the queued request and fence settle");
}

#[tokio::test]
async fn panics_preserve_submission_progress_and_the_original_join_failure() {
    let port = Port::new(Gate::closed(), Gate::closed());
    let stream = StreamKey::from_slice(b"settled");
    port.claim(&stream).await;
    let (answer_causes, family) = timeout(DEADLINE, async move {
        let live = Live::start(DurableEntity::new(port)).await;
        let counters = live.family();
        let before = counters.entity("before".into());
        let before = before
            .call(&live, |reply| {
                DurableCall::new(Probe::Panic(PanicAt::BeforeSubmission), reply)
            })
            .await
            .expect("pre-submission panic answers");
        let Answer::Interrupted(Interruption::BeforeSubmission(InterruptedBy::Panic(before))) =
            before
        else {
            panic!("the first panic proves no submission");
        };
        assert_eq!(
            before.inspect(|payload| payload.downcast_ref::<&str>().copied()),
            Some("before submission")
        );

        let submitted = counters.entity("submitted".into());
        let submitted = submitted
            .call(&live, |reply| {
                DurableCall::new(Probe::Panic(PanicAt::Submission), reply)
            })
            .await
            .expect("submission panic answers");
        let Answer::Interrupted(Interruption::Uncertain(InterruptedBy::Panic(submitted))) =
            submitted
        else {
            panic!("the second panic preserves uncertainty");
        };
        assert_eq!(
            submitted.inspect(|payload| payload.downcast_ref::<&str>().copied()),
            Some("during submission")
        );

        let committed = counters.entity("settled".into());
        let committed = committed
            .call(&live, |reply| {
                DurableCall::new(Probe::Panic(PanicAt::AfterCommit), reply)
            })
            .await
            .expect("post-commit panic still answers");
        assert!(
            matches!(committed, Answer::Outcome(Outcome::Committed(receipt))
            if receipt.version == Some(Version::INITIAL) && receipt.position.is_some())
        );
        drop(counters);
        ([before, submitted], live.retire().await)
    })
    .await
    .expect("jobs answer and family shutdown joins");
    let EntityShutdown::Unsettled { failures, .. } = family.shutdown() else {
        panic!("family retains the three job failures");
    };
    assert_eq!(failures.len(), 3);
    assert!(failures.iter().all(tokio::task::JoinError::is_panic));
    let shutdown = family.into_parts().shutdown;
    let EntityShutdown::Unsettled { failures, .. } = shutdown else {
        panic!("family hands over its original join errors");
    };
    let causes: Vec<_> = failures
        .into_iter()
        .map(|failure| {
            *failure
                .into_panic()
                .downcast::<Arc<DurablePanic>>()
                .expect("exact panic custody")
        })
        .collect();
    for answer in &answer_causes {
        assert!(causes.iter().any(|cause| Arc::ptr_eq(answer, cause)));
    }
    assert!(causes.iter().any(|cause| {
        cause.inspect(|payload| payload.downcast_ref::<&str>().copied() == Some("after commit"))
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capacity_one_stays_charged_during_orphaned_session_disposal() {
    let writes = Gate::closed();
    let port = Port::new(Gate::closed(), Arc::clone(&writes));
    port.claim(&StreamKey::from_slice(b"orphan")).await;
    let one = NonZeroUsize::MIN;
    let definition = DurableEntity::new(port).losing_fence();
    let capacity = EntityCapacity::new(one, one).expect("capacity one");
    timeout(DEADLINE, async move {
        let live = Live::start_family(definition, DirectoryConfig::default(), capacity, None).await;
        let counter = live.family().entity("orphan".into());
        let source = counter.clone();
        let client = live.caller();
        let (arrived, dropping) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::sync_channel(1);
        let disposal = Disposal { arrived: Some(arrived), release: wait };
        let original = tokio::spawn(async move {
            source.call(&client, |reply| DurableCall::new(Probe::Orphan { reply: vec![42], disposal }, reply)).await
        });
        writes.entered(1).await;
        let retired = live.family().retire_entity(&"orphan".into()).await.expect("forced source retirement");
        assert!(matches!(retired, RetirementMode::Forced(_)));
        writes.release.add_permits(1);
        dropping.await.expect("the orphan destructor has possession of the old session");
        let original = original.await.expect("original caller task").expect("reply published before disposal");
        assert!(matches!(original, Answer::Outcome(Outcome::Committed(receipt)) if receipt.version == Some(Version::INITIAL)));
        let replacement = counter.call(&live, |reply| DurableCall::new(Probe::Recover, reply)).await.expect("replacement sees the whole job charge");
        assert!(matches!(replacement, Answer::Busy(Probe::Recover)));
        release.send(()).expect("finish orphan disposal");
        loop {
            let result = counter.call(&live, |reply| DurableCall::new(Probe::Recover, reply)).await.expect("recover after disposal");
            match result {
                Answer::Outcome(Outcome::Lookup(CommandLookup::Recorded(_))) => break,
                Answer::Busy(Probe::Recover) => tokio::task::yield_now().await,
                _ => panic!("replacement resolves the original result once capacity returns"),
            }
        }
        assert_eq!(writes.calls(), 1);
        live.shut_down().await;
    }).await.expect("retirement, disposal and replacement finish");
}
