//! The two C-06 ledgers that start with persisted state their codec cannot replay. SIM and live
//! seed, credit and drain them through this one path, over any store.

use core::convert::Infallible;
use core::mem;
use core::num::NonZeroU32;
use std::sync::Arc;

use mnesis::Version;
use mnesis_store::bytes::Bytes;
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{
    Encode, PendingBatch, RawEventStore, SchemaVersion, Store, StreamKey, pending_envelope,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::application::App;
use crate::durable::{
    Decision, EntityError, EntityRef, Handled, IncompatibleEvent, MnesisReminders, Namespace,
    ReminderRefusal, Resolution, StoreConfig,
};
use crate::entity::EntityId;
use crate::ports::reminder::{
    PersistentTimestamp, ReminderCycleReport, ReminderDeliveryOutcome, ReminderDeliveryPort,
    ReminderDispatch, ReminderDispatcher, ReminderDraft, ReminderItemFailure, ReminderPort,
    ReminderSchedule,
};
use crate::prelude::Hosted;

use super::durable_ledger::{
    CampaignCodec, CodecRelease, Credit, LedgerDecodeError, LedgerEvent, RecipientLedger, Seed,
    SeedMark, Wake,
};
use super::durable_sim::LedgerReply;
use super::law::{C06_CATCH_UP_POLICY, C06_FIRST_DUE_MS, C06_INTERVAL_MS, WakeSubject};

const REMINDER_ID: u32 = 1;
/// Newer than the schema that the runtime reads.
const FUTURE_SCHEMA: SchemaVersion =
    SchemaVersion::new(NonZeroU32::new(2).expect("nonzero schema version"));

pub(super) type SubjectEntity<Backend> = EntityRef<RecipientLedger, Backend, CampaignCodec>;
type SubjectError<Backend> = EntityError<Backend, RecipientLedger, CampaignCodec, Infallible>;
type SubjectReport<Backend> =
    ReminderCycleReport<<MnesisReminders<Backend> as ReminderPort>::Error, SubjectError<Backend>>;

pub(super) const fn subject_id(subject: WakeSubject) -> &'static str {
    match subject {
        WakeSubject::CorruptRecovered => "corrupt-recovered",
        WakeSubject::FutureSchemaQuarantined => "future-schema",
    }
}

/// Write the persisted state of both C-06 subjects, each with one periodic reminder.
///
/// The second event of [`WakeSubject::FutureSchemaQuarantined`] has a newer schema than the runtime
/// reads. No aggregate command can write one, so it is a raw append. Its payload is unreadable too, so
/// a runtime that decodes before it checks the schema reports the wrong cause.
pub(super) async fn seed_subjects<Backend>(store: Store<Backend>, namespace: Namespace)
where
    Backend: PolicyInbox + Send + Sync + 'static,
{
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

/// One credit that the caller sends to a ledger without the outbox.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DirectCredit {
    pub(super) credit: Credit,
    pub(super) subject: WakeSubject,
}

/// A credit that anything but a campaign quarantine stopped. Its caller gets no answer, and no
/// healthy run records one.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct StoppedCredit {
    pub(super) direct: DirectCredit,
    pub(super) error: String,
}

/// Why the runtime refused to replay a ledger.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum QuarantineCause {
    FutureSchema,
    Decode,
}

/// The cause of a campaign quarantine, or `None` when something else stopped the ledger.
fn quarantine_cause<Backend: PolicyInbox + 'static>(
    error: &SubjectError<Backend>,
) -> Option<QuarantineCause> {
    let EntityError::Store(resolution) = error else {
        return None;
    };
    let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
        return None;
    };
    match quarantine.cause() {
        IncompatibleEvent::FutureSchema => Some(QuarantineCause::FutureSchema),
        IncompatibleEvent::Decode(LedgerDecodeError::UnreadableSeed) => {
            Some(QuarantineCause::Decode)
        }
        IncompatibleEvent::Decode(LedgerDecodeError::Json(_)) | IncompatibleEvent::Replay(_) => {
            None
        }
    }
}

/// Run one direct credit. The refusal comes from the entity, not from admission. An error is any
/// stop other than a campaign quarantine, so it proves neither an apply nor a refusal.
pub(super) async fn credit_subject<Backend: PolicyInbox + 'static>(
    entity: &SubjectEntity<Backend>,
    credit: Credit,
) -> Result<LedgerReply, SubjectError<Backend>> {
    match entity.handle(credit).await {
        Ok(Decision::Changed(state)) => Ok(LedgerReply::Applied(state.settled[&credit.call])),
        Ok(Decision::NoOp(_)) => panic!("a credit always changes the ledger"),
        Ok(Decision::Rejected(rejection)) => match rejection {},
        Err(error) => quarantine_cause(&error)
            .map(LedgerReply::Quarantined)
            .ok_or(error),
    }
}

/// The claim that one reminder cycle committed.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum CommittedClaim {
    First,
    /// The claim of an earlier hosting epoch, taken over.
    Adopted,
}

/// How the delivery of one reminder cycle ended.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum ReminderSettlement {
    /// The ledger is quarantined; the claim stays open.
    Refused(QuarantineCause),
    /// The tick is consumed and another missed tick is still to be replayed.
    ConsumedBeforeReplay,
    Consumed,
    /// Any other end, with its report or error. No campaign run expects one.
    Unexpected(String),
}

/// What one production reminder cycle did with the one reminder of its subject.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct DrainedReminders {
    pub(super) subject: WakeSubject,
    /// `None` when the claim of this epoch was already committed, or nothing was due.
    pub(super) claim: Option<CommittedClaim>,
    /// `None` when nothing was due.
    pub(super) settlement: Option<ReminderSettlement>,
}

/// One reminder cycle and the ticks that woke its ledger.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct ReminderDrain {
    pub(super) woken: Vec<Wake>,
    pub(super) drained: DrainedReminders,
}

/// Production [`ReminderDeliveryPort`] seam: each claimed tick is one command on the ledger.
struct LedgerReminderDelivery<Backend: PolicyInbox + 'static> {
    entity: SubjectEntity<Backend>,
    woken: Mutex<Vec<Wake>>,
}

impl<Backend> ReminderDeliveryPort for LedgerReminderDelivery<Backend>
where
    Backend: PolicyInbox + Send + Sync + 'static,
{
    type Error = SubjectError<Backend>;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, SubjectError<Backend>> {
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
        match self.entity.deliver_reminder(dispatch, wake).await {
            Ok(Handled::Decided(Decision::Changed(_))) => {
                self.woken.lock().push(wake);
                Ok(ReminderDeliveryOutcome::Consumed)
            }
            Ok(Handled::Decided(Decision::NoOp(_))) => panic!("a wake always changes the ledger"),
            Ok(Handled::Decided(Decision::Rejected(rejection))) => match rejection {},
            Ok(Handled::Recorded(_)) => Ok(ReminderDeliveryOutcome::AlreadyConsumed),
            Err(EntityError::ReminderRefused(
                ReminderRefusal::Absent | ReminderRefusal::StaleDelivery,
            )) => Ok(ReminderDeliveryOutcome::Stale),
            Err(EntityError::ReminderRefused(ReminderRefusal::EpochFenced(mismatch))) => {
                Ok(ReminderDeliveryOutcome::EpochFenced {
                    observed: mismatch.current(),
                })
            }
            Err(EntityError::WriterNotActive { .. } | EntityError::Busy) => {
                Ok(ReminderDeliveryOutcome::Deferred)
            }
            Err(EntityError::UncertainReminder { .. }) => Ok(ReminderDeliveryOutcome::Uncertain),
            Err(other) => Err(other),
        }
    }
}

/// One reminder commits at most one claim in a cycle, and nothing else competes for it.
fn classify_cycle<Backend: PolicyInbox + 'static>(
    subject: WakeSubject,
    report: &SubjectReport<Backend>,
) -> DrainedReminders {
    let unexpected = || ReminderSettlement::Unexpected(format!("{report:?}"));
    let ended = |claim, settlement| DrainedReminders {
        subject,
        claim,
        settlement,
    };
    let ReminderCycleReport {
        claimed,
        adopted,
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
        return ended(None, Some(unexpected()));
    };
    let claim = match (claimed, adopted) {
        (0, 0) => None,
        (1, 0) => Some(CommittedClaim::First),
        (0, 1) => Some(CommittedClaim::Adopted),
        _ => return ended(None, Some(unexpected())),
    };
    let settlement = match (consumed, uncertain, replay_pending, failures.as_slice()) {
        (0, 0, 0, []) if claim.is_none() => None,
        (1, 0, 0, []) => Some(ReminderSettlement::Consumed),
        (1, 0, 1, []) => Some(ReminderSettlement::ConsumedBeforeReplay),
        (0, 1, 0, [ReminderItemFailure::DeliveryFailed { cause, .. }]) => {
            Some(quarantine_cause(cause).map_or_else(unexpected, ReminderSettlement::Refused))
        }
        _ => Some(unexpected()),
    };
    ended(claim, settlement)
}

/// Run one production reminder cycle of `subject` at `now`.
pub(super) async fn drain_subject<Backend>(
    entity: SubjectEntity<Backend>,
    reminders: MnesisReminders<Backend>,
    subject: WakeSubject,
    now: PersistentTimestamp,
) -> ReminderDrain
where
    Backend: PolicyInbox + Send + Sync + 'static,
{
    let stopped = |cause: String| ReminderDrain {
        woken: Vec::new(),
        drained: DrainedReminders {
            subject,
            claim: None,
            settlement: Some(ReminderSettlement::Unexpected(cause)),
        },
    };
    // A cold ledger only defers a delivery. A quarantined one keeps the writer that it claimed.
    let epoch = match entity.activate().await {
        Ok(epoch) => epoch,
        Err(error) if quarantine_cause(&error).is_some() => match entity.hosting_epoch().await {
            Ok(Some(epoch)) => epoch,
            other => return stopped(format!("a quarantined ledger keeps its writer: {other:?}")),
        },
        Err(error) => return stopped(format!("the ledger did not activate: {error:?}")),
    };
    let scope = entity.reminder_scope();
    let delivery = Arc::new(LedgerReminderDelivery {
        entity,
        woken: Mutex::default(),
    });
    let report = ReminderDispatcher::standard(Arc::new(reminders), Arc::clone(&delivery))
        .drain_scope(&scope, epoch, now)
        .await;
    let woken = mem::take(&mut *delivery.woken.lock());
    match report {
        Ok(report) => ReminderDrain {
            woken,
            drained: classify_cycle::<Backend>(subject, &report),
        },
        Err(error) => ReminderDrain {
            woken,
            ..stopped(format!("the store did not load the reminders: {error:?}"))
        },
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
            Version::INITIAL,
            SchemaVersion::INITIAL,
            Bytes::from_static(b"not json"),
        )
        .await;
        let codec = CampaignCodec::new(CodecRelease::Corrected);
        let app = App::new()
            .store(StoreConfig::new(store).codec(codec))
            .actor(RecipientLedger.namespace(namespace))
            .start()
            .await
            .expect("the application starts");
        let entity = app.entity::<RecipientLedger, _>(subject_id(subject));
        let credit = Credit {
            call: CallId(1),
            by: 1,
        };

        let stopped = credit_subject(&entity, credit).await;
        let drain = drain_subject(
            entity,
            app.reminders_for::<RecipientLedger, _>(),
            subject,
            PersistentTimestamp::from_unix_millis(C06_RECOVERED_AT_MS),
        )
        .await;

        let Err(EntityError::Store(resolution)) = stopped else {
            panic!("an unclassified stop is no ledger reply, got {stopped:?}");
        };
        let Resolution::Quarantined(quarantine) = resolution.as_ref() else {
            panic!("the runtime quarantines an event that it cannot decode");
        };
        assert!(matches!(
            quarantine.cause(),
            IncompatibleEvent::Decode(LedgerDecodeError::Json(_))
        ));
        assert_eq!(drain.woken, []);
        assert_eq!(drain.drained.claim, None);
        assert!(
            matches!(
                drain.drained.settlement,
                Some(ReminderSettlement::Unexpected(_))
            ),
            "unexpected settlement: {:?}",
            drain.drained.settlement
        );
    }
}
