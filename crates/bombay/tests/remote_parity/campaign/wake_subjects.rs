//! The two C-06 ledgers that start with persisted state their codec cannot replay. SIM and live
//! seed, credit and drain them through this one path, over any store.

use core::convert::Infallible;
use core::mem;
use core::num::NonZeroU32;
use core::time::Duration;
use std::sync::Arc;

use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::{
    Encode, PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::time::sleep;

use crate::application::App;
use crate::durable::{
    Decision, DurableStoreBackend, EntityError, EntityRef, Handled, IncompatibleEvent, JobChange,
    JobDraft, JobQueue, JobRefusal, JobSource, Namespace, ProjectedEvent, Resolution, StoreConfig,
};
use crate::entity::EntityId;
use crate::ports::job::{
    JobAttempt, JobDelivery, JobOutcome, JobPeriod, JobQueueSchema, JobSchedule, JobWorker,
    Occurrence, PersistentTimestamp, RetryPolicy, UniqueKey,
};
use crate::prelude::Hosted;

use super::durable_evidence::{Credit, DrainedWakes, QuarantineCause, WakeRun, WakeSettlement};
use super::durable_ledger::{
    CampaignCodec, CodecRelease, LedgerDecodeError, LedgerEvent, LedgerState, RecipientLedger,
    Seed, SeedMark, Wake,
};
use super::durable_sim::LedgerReply;
use super::job_cycle::{JobCycle, PendingRetries, SharedAttempts};
use super::law::{C06_FIRST_DUE_MS, C06_INTERVAL_MS, C06_MISSED_TICKS, WakeSubject};

const TIMER_ID: u32 = 1;
/// The stored type of the event that sets a timer.
const ARMED: &str = "Armed";
/// The pause before a wake is offered again to a ledger whose queue still reads its last event.
const INTAKE_PAUSE: Duration = Duration::from_millis(10);
/// Newer than the schema that the runtime reads.
const FUTURE_SCHEMA: SchemaVersion =
    SchemaVersion::new(NonZeroU32::new(2).expect("nonzero schema version"));

pub(super) type SubjectEntity = EntityRef<RecipientLedger>;
type SubjectError = EntityError<RecipientLedger>;

/// The queue of one subject, so that a cycle runs the wake of that subject alone.
trait WakeQueue: JobQueueSchema<Payload = TimerJob> {
    const SUBJECT: WakeSubject;
}

/// What a wake job carries. Its due time is stored in its row.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct TimerJob {
    timer: u32,
}

struct CorruptWakes;

impl JobQueueSchema for CorruptWakes {
    const NAME: &'static str = "campaign-corrupt-wakes";
    type Payload = TimerJob;
}

impl WakeQueue for CorruptWakes {
    const SUBJECT: WakeSubject = WakeSubject::CorruptRecovered;
}

struct FutureWakes;

impl JobQueueSchema for FutureWakes {
    const NAME: &'static str = "campaign-future-wakes";
    type Payload = TimerJob;
}

impl WakeQueue for FutureWakes {
    const SUBJECT: WakeSubject = WakeSubject::FutureSchemaQuarantined;
}

/// Turns the event that sets the timer of a subject into its periodic job.
///
/// It refuses every other event undecoded, so an event that the codec cannot read stops the
/// ledger that holds it and not the queue.
struct TimerSource;

impl<Q: WakeQueue> JobSource<Q> for TimerSource {
    type Event = LedgerEvent;

    fn accepts(&self, _stream: &StreamKey, event_type: &str) -> bool {
        event_type == ARMED
    }

    fn changes(
        &self,
        event: &ProjectedEvent<LedgerEvent>,
    ) -> impl IntoIterator<Item = JobChange<Q>> {
        match event.event {
            LedgerEvent::Armed { subject, timer } if subject == Q::SUBJECT => {
                Some(JobChange::Enqueue(timer_job(timer)))
            }
            LedgerEvent::Armed { .. }
            | LedgerEvent::Credited { .. }
            | LedgerEvent::Seeded(_)
            | LedgerEvent::Woken { .. } => None,
        }
    }
}

fn timer_job<Q: WakeQueue>(timer: u32) -> JobDraft<Q> {
    let key = UniqueKey::new(timer.to_be_bytes().as_slice()).expect("a short unique key");
    JobDraft::new(TimerJob { timer })
        .scheduled(JobSchedule::Every {
            first: PersistentTimestamp::from_unix_millis(C06_FIRST_DUE_MS),
            period: JobPeriod::from_millis(C06_INTERVAL_MS),
            missed: C06_MISSED_TICKS,
        })
        .unique(key)
}

/// The delays of all recovery cycles together stay far below the period of a timer.
fn wake_retry() -> RetryPolicy {
    RetryPolicy::new(
        Duration::from_millis(1),
        Duration::from_millis(2),
        2.0,
        NonZeroU32::new(64).expect("positive attempts"),
    )
    .expect("ordered backoff bounds")
}

pub(super) const fn subject_id(subject: WakeSubject) -> &'static str {
    match subject {
        WakeSubject::CorruptRecovered => "corrupt-recovered",
        WakeSubject::FutureSchemaQuarantined => "future-schema",
    }
}

/// Write the persisted state of both C-06 subjects, each with one periodic timer.
///
/// The last event of [`WakeSubject::FutureSchemaQuarantined`] has a newer schema than the runtime
/// reads. No aggregate command can write one, so it is a raw append. Its payload is unreadable too, so
/// a runtime that decodes before it checks the schema reports the wrong cause.
pub(super) async fn seed_subjects<Backend>(store: Store<Backend>, namespace: Namespace)
where
    Backend: DurableStoreBackend,
{
    let raw = store.clone();
    let mut app = App::begin()
        .store(
            StoreConfig::new(store)
                .codec(CampaignCodec::new(CodecRelease::Corrected))
                .namespace(namespace.clone()),
        )
        .open()
        .await
        .expect("the seeding application starts");
    let entities = app
        .entity(RecipientLedger.namespace(namespace.clone()))
        .await
        .expect("the seeding application starts");
    let app = app.ready().await.expect("the seeding application starts");
    for (subject, mark) in [
        (WakeSubject::CorruptRecovered, SeedMark::Unreadable),
        (WakeSubject::FutureSchemaQuarantined, SeedMark::Plain),
    ] {
        let seeded = entities
            .get(subject_id(subject))
            .handle(Seed {
                mark,
                subject,
                timer: TIMER_ID,
            })
            .await
            .expect("the seeder commits the first events");
        assert!(
            matches!(seeded, Decision::Changed(_)),
            "a seed commits its mark and its timer"
        );
    }

    let future = subject_id(WakeSubject::FutureSchemaQuarantined);
    let head = entities
        .get(future)
        .version()
        .await
        .expect("the seeder reads its stream head")
        .expect("the seeded stream has events");
    app.shutdown()
        .await
        .expect("the seeding application shuts down");
    let payload = CampaignCodec::new(CodecRelease::Corrected)
        .encode(&LedgerEvent::Seeded(SeedMark::Unreadable))
        .expect("encode the future event");
    append_event(
        &raw,
        &namespace.stream(&EntityId::new(future)),
        head,
        FUTURE_SCHEMA,
        payload,
    )
    .await;
}

/// Append one event that no aggregate command writes.
async fn append_event<Backend: RawEventStore>(
    store: &Store<Backend>,
    stream: &StreamKey,
    head: Version,
    schema: SchemaVersion,
    payload: Bytes,
) {
    let envelope = pending_envelope(head.next().expect("a short stream"))
        .event_type("Seeded")
        .payload(payload)
        .schema_version(schema)
        .build()
        .expect("a valid raw envelope");
    let _position = store
        .raw()
        .append(stream, Some(head), PendingBatch::from_parts(&envelope, &[]))
        .await
        .expect("the store accepts a raw append");
}

/// The cause of a campaign quarantine, or `None` when something else stopped the ledger.
fn quarantine_cause(error: &SubjectError) -> Option<QuarantineCause> {
    let EntityError::Store(resolution) = error else {
        return None;
    };
    let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
        return None;
    };
    match quarantine.cause() {
        IncompatibleEvent::FutureSchema => Some(QuarantineCause::FutureSchema),
        IncompatibleEvent::Decode(cause) => match cause.downcast_ref()? {
            LedgerDecodeError::UnreadableSeed => Some(QuarantineCause::Decode),
            LedgerDecodeError::Json(_) => None,
        },
        IncompatibleEvent::Replay(_) => None,
    }
}

/// Run one direct credit. The refusal comes from the entity, not from admission. An error is any
/// stop other than a campaign quarantine, so it proves neither an apply nor a refusal.
pub(super) async fn credit_subject(
    entity: &SubjectEntity,
    credit: Credit,
) -> Result<LedgerReply, SubjectError> {
    match entity.handle(credit).await {
        Ok(Decision::Changed(state)) => Ok(LedgerReply::Applied(state.settled[&credit.call])),
        Ok(Decision::NoOp(_)) => panic!("a credit always changes the ledger"),
        Ok(Decision::Rejected(rejection)) => match rejection {},
        Err(error) => quarantine_cause(&error)
            .map(LedgerReply::Quarantined)
            .ok_or(error),
    }
}

/// One wake cycle and the runs that woke its ledger.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct WakeDrain {
    pub(super) woken: Vec<Wake>,
    pub(super) drained: DrainedWakes,
}

/// One run and the wake that it offered.
struct OfferedWake {
    wake: Wake,
    run: WakeRun,
}

/// Production [`JobWorker`] seam: each run of a wake job is one command on the ledger that set
/// the timer.
struct WakeWorker<Q: WakeQueue> {
    entity: SubjectEntity,
    queue: watch::Receiver<Option<JobQueue<Q>>>,
    offered: Arc<Mutex<Vec<OfferedWake>>>,
}

impl<Q: WakeQueue> WakeWorker<Q> {
    /// The due time that the queue stored for the running occurrence.
    async fn due(&self, delivery: &JobDelivery) -> u64 {
        let mut lent = self.queue.clone();
        let queue = lent
            .wait_for(Option::is_some)
            .await
            .expect("the cycle lends its queue")
            .clone()
            .expect("the lent queue is present");
        let status = queue
            .status(delivery.id())
            .await
            .expect("the queue reads the running job")
            .expect("a running job has a row");
        status.row().fields().due.unix_millis()
    }

    async fn offer(
        &self,
        delivery: &JobDelivery,
        wake: Wake,
    ) -> Result<Handled<LedgerState, Infallible>, SubjectError> {
        loop {
            match self.entity.handle_job(delivery, wake).await {
                Err(error) if behind_its_queue(&error) => sleep(INTAKE_PAUSE).await,
                handled => return handled,
            }
        }
    }
}

/// Whether the queue has not yet read the last event of the ledger. The next offer can succeed.
fn behind_its_queue(error: &SubjectError) -> bool {
    let EntityError::Store(resolution) = error else {
        return false;
    };
    matches!(
        resolution.as_ref(),
        Resolution::JobRefused(JobRefusal::IntakeBehind)
    )
}

fn settlement(handled: &Result<Handled<LedgerState, Infallible>, SubjectError>) -> WakeSettlement {
    match handled {
        Ok(Handled::Decided(Decision::Changed(_))) => WakeSettlement::Consumed,
        Ok(Handled::Decided(Decision::NoOp(_))) => panic!("a wake always changes the ledger"),
        Ok(Handled::Decided(Decision::Rejected(rejection))) => match *rejection {},
        Ok(Handled::Recorded(recorded)) => {
            WakeSettlement::Unexpected(format!("the wake was applied before: {recorded:?}"))
        }
        Err(error) => quarantine_cause(error).map_or_else(
            || WakeSettlement::Unexpected(format!("{error:?}")),
            WakeSettlement::Refused,
        ),
    }
}

impl<Q: WakeQueue> JobWorker<Q> for WakeWorker<Q> {
    type Error = SubjectError;

    async fn run(&self, attempt: JobAttempt<TimerJob>) -> Result<JobOutcome, SubjectError> {
        let delivery = attempt.delivery();
        let Occurrence::Repeat(occurrence) = delivery.occurrence() else {
            panic!("a timer repeats");
        };
        let wake = Wake {
            timer: attempt.payload().timer,
            due: self.due(delivery).await,
        };
        let handled = self.offer(delivery, wake).await;
        self.offered.lock().push(OfferedWake {
            wake,
            run: WakeRun {
                occurrence,
                attempt: attempt.attempt(),
                settlement: settlement(&handled),
            },
        });
        handled.map(|_answer| JobOutcome::Done)
    }
}

/// The store, partition and codec release that host the queues of both subjects.
pub(super) struct WakeHost<Backend> {
    pub(super) store: Store<Backend>,
    pub(super) namespace: Namespace,
    pub(super) release: CodecRelease,
}

impl<Backend: DurableStoreBackend> WakeHost<Backend> {
    /// Run one production queue cycle of `subject`, whose ledger is `entity`, at `now`.
    pub(super) async fn drain(
        &self,
        entity: SubjectEntity,
        subject: WakeSubject,
        now: PersistentTimestamp,
    ) -> WakeDrain {
        match subject {
            WakeSubject::CorruptRecovered => self.drain_queue::<CorruptWakes>(entity, now).await,
            WakeSubject::FutureSchemaQuarantined => {
                self.drain_queue::<FutureWakes>(entity, now).await
            }
        }
    }

    async fn drain_queue<Q: WakeQueue>(
        &self,
        entity: SubjectEntity,
        now: PersistentTimestamp,
    ) -> WakeDrain {
        let queue = watch::Sender::new(None);
        let offered = Arc::new(Mutex::new(Vec::new()));
        let worker = WakeWorker::<Q> {
            entity,
            queue: queue.subscribe(),
            offered: Arc::clone(&offered),
        };
        let _end = JobCycle {
            store: self.store.clone(),
            namespace: self.namespace.clone(),
            now,
            retry: wake_retry(),
            pending: PendingRetries::PassDelay,
            queue,
            attempts: SharedAttempts::<Q>::default(),
        }
        .run::<RecipientLedger, _, _, _>(CampaignCodec::new(self.release), TimerSource, worker)
        .await;
        let offered = mem::take(&mut *offered.lock());
        WakeDrain {
            woken: offered
                .iter()
                .filter(|offer| offer.run.settlement == WakeSettlement::Consumed)
                .map(|offer| offer.wake)
                .collect(),
            drained: DrainedWakes {
                subject: Q::SUBJECT,
                runs: offered.into_iter().map(|offer| offer.run).collect(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use bombay_durable_drivers::memory::InMemoryStore;

    use super::super::super::peer::{HOST_AID, parity_deployment, parse_aid};
    use super::super::durable_sim::{RECIPIENT_FAMILY, ledger_namespace};
    use super::super::law::{C06_RECOVERED_AT_MS, CallId};
    use super::*;

    /// The seeder writes no invalid JSON, so neither path may report a seeded quarantine cause.
    #[tokio::test]
    async fn a_ledger_stopped_by_another_cause_is_reported_and_not_classified() {
        let subject = WakeSubject::CorruptRecovered;
        let store = InMemoryStore::new().into_store();
        let namespace =
            ledger_namespace(parity_deployment(), RECIPIENT_FAMILY, &parse_aid(HOST_AID));
        seed_subjects(store.clone(), namespace.clone()).await;
        append_event(
            &store,
            &namespace.stream(&EntityId::new(subject_id(subject))),
            Version::INITIAL.next().expect("a second version"),
            SchemaVersion::INITIAL,
            Bytes::from_static(b"not json"),
        )
        .await;
        let codec = CampaignCodec::new(CodecRelease::Corrected);
        let wakes = WakeHost {
            store: store.clone(),
            namespace: namespace.clone(),
            release: CodecRelease::Corrected,
        };
        let mut app = App::begin()
            .store(
                StoreConfig::new(store)
                    .codec(codec)
                    .namespace(namespace.clone()),
            )
            .open()
            .await
            .expect("the application starts");
        let entities = app
            .entity(RecipientLedger.namespace(namespace))
            .await
            .expect("the application starts");
        let _app = app.ready().await.expect("the application starts");
        let entity = entities.get(subject_id(subject));
        let credit = Credit {
            call: CallId(1),
            by: 1,
        };

        let stopped = credit_subject(&entity, credit).await;
        let now = PersistentTimestamp::from_unix_millis(C06_RECOVERED_AT_MS);
        let drain = wakes.drain(entity, subject, now).await;

        let Err(EntityError::Store(resolution)) = stopped else {
            panic!("an unclassified stop is no ledger reply, got {stopped:?}");
        };
        let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
            panic!("the runtime quarantines an event that it cannot decode");
        };
        assert!(matches!(
            quarantine.cause(),
            IncompatibleEvent::Decode(cause)
                if matches!(cause.downcast_ref(), Some(LedgerDecodeError::Json(_)))
        ));
        assert_eq!(drain.woken, []);
        let [run] = drain.drained.runs.as_slice() else {
            panic!("one wake runs once in a cycle, got {:?}", drain.drained);
        };
        assert_eq!((run.occurrence.get(), run.attempt.get()), (1, 1));
        assert!(
            matches!(run.settlement, WakeSettlement::Unexpected(_)),
            "unexpected settlement: {:?}",
            run.settlement
        );
    }
}
