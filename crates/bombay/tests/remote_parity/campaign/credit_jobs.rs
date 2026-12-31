//! The queue of the C-05 cases: each committed credit of an [`OriginLedger`] is one job, and one
//! relay cycle sends every due credit to the recipient ledger. SIM and live relay through this one
//! path, over any store and any transport.

use core::num::NonZeroU32;
use core::time::Duration;
use std::collections::BTreeSet;

use mnesis_store::{JsonCodec, Store};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::durable::{
    Decision, DurableStoreBackend, EntityRef, JobChange, JobDraft, JobSource, Namespace,
    ProjectedEvent,
};
use crate::ports::job::{
    DiscardReason, JobId, JobPhase, JobQueueName, JobQueueSchema, JobWorker, PersistentTimestamp,
    RetryPolicy,
};

use super::durable_evidence::{Credit, DrainedJobs};
use super::durable_ledger::{LedgerEvent, OriginLedger};
use super::job_cycle::{CycleEnd, JobCycle, PendingRetries, SharedAttempts};
use super::law::CallId;

pub(super) struct CreditJobs;

impl JobQueueSchema for CreditJobs {
    const NAME: &'static str = "campaign-credits";
    type Payload = Credit;
}

pub(super) fn credit_queue() -> JobQueueName {
    JobQueueName::new(CreditJobs::NAME).expect("a valid queue name")
}

/// The credit that a received job carries, or `None` for any other payload.
pub(super) fn credit_of(payload: &[u8]) -> Option<Credit> {
    ciborium::from_reader(payload).ok()
}

struct CreditSource;

impl JobSource<CreditJobs> for CreditSource {
    type Event = LedgerEvent;

    fn changes(
        &self,
        event: &ProjectedEvent<LedgerEvent>,
    ) -> impl IntoIterator<Item = JobChange<CreditJobs>> {
        match event.event {
            LedgerEvent::Credited { call, by } => {
                Some(JobChange::Enqueue(JobDraft::new(Credit { call, by })))
            }
            LedgerEvent::Seeded(_) | LedgerEvent::Armed { .. } | LedgerEvent::Woken { .. } => None,
        }
    }
}

/// A retry budget that the campaign cannot exhaust, with delays below the second between two
/// cycles.
fn relay_retry() -> RetryPolicy {
    RetryPolicy::new(
        Duration::from_millis(50),
        Duration::from_millis(200),
        2.0,
        NonZeroU32::new(64).expect("positive attempts"),
    )
    .expect("ordered backoff bounds")
}

/// Commit the credit. Its event is the job, so nothing else has to be written.
pub(super) async fn commit_credit(entity: &EntityRef<OriginLedger>, credit: Credit) {
    let decision = entity
        .handle(credit)
        .await
        .expect("the origin commits its credit");
    assert!(
        matches!(decision, Decision::Changed(_)),
        "a credit commits a new event"
    );
}

/// What one relay cycle left behind, with the calls whose acknowledgement it received.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct LedgerDrain {
    pub(super) drained: DrainedJobs,
    pub(super) published: Vec<CallId>,
}

/// The origin whose credits a relay cycle sends.
pub(super) struct CreditOrigin<Backend> {
    pub(super) store: Store<Backend>,
    pub(super) namespace: Namespace,
}

impl<Backend: DurableStoreBackend> CreditOrigin<Backend> {
    /// One relay cycle at `now`, which gives every due credit to `transport` once.
    pub(super) async fn relay<Transport: JobWorker<CreditJobs>>(
        &self,
        transport: Transport,
        now: PersistentTimestamp,
        attempts: SharedAttempts<CreditJobs>,
    ) -> LedgerDrain {
        let end = JobCycle {
            store: self.store.clone(),
            namespace: self.namespace.clone(),
            now,
            retry: relay_retry(),
            pending: PendingRetries::Wait,
            queue: watch::Sender::new(None),
            attempts,
        }
        .run::<OriginLedger, _, _, _>(JsonCodec::default(), CreditSource, transport)
        .await;
        ledger_drain(&end)
    }
}

fn ledger_drain(end: &CycleEnd<CreditJobs>) -> LedgerDrain {
    let count = |wanted: fn(&JobPhase) -> bool| {
        end.rows
            .values()
            .filter(|row| wanted(&row.fields().phase))
            .count()
    };
    let phase_of = |id: &JobId| end.rows.get(id).map(|row| &row.fields().phase);
    let published: BTreeSet<CallId> = end
        .started
        .iter()
        .filter(|(id, _)| phase_of(id) == Some(&JobPhase::Done))
        .map(|(_, credit)| credit.call)
        .collect();
    LedgerDrain {
        drained: DrainedJobs {
            remaining: count(|phase| {
                matches!(phase, JobPhase::Scheduled | JobPhase::Running { .. })
            }),
            exhausted: count(|phase| {
                matches!(phase, JobPhase::Discarded(DiscardReason::AttemptsExhausted))
            }),
            discarded: count(|phase| {
                matches!(
                    phase,
                    JobPhase::Discarded(
                        DiscardReason::Rejected(_)
                            | DiscardReason::Undecodable
                            | DiscardReason::ScheduleOverflow
                    )
                )
            }),
            unsettled: end
                .started
                .keys()
                .filter(|id| matches!(phase_of(id), None | Some(JobPhase::Running { .. })))
                .count(),
        },
        published: published.into_iter().collect(),
    }
}
