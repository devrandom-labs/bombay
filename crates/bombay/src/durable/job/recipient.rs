//! Whether an Entity may still apply a job that it set for itself.

use core::num::NonZeroU32;
use core::time::Duration;

use mnesis_store::checkpoint::{CheckpointHydrated, CheckpointStore};
use mnesis_store::table::{StateTableStore, TableError};
use mnesis_store::{AllWatermarkStore, RawEventStore, Store, StoreError};
use tokio::time::{sleep, timeout};

use super::super::error_cause::SharedError;
use super::super::fault_escalation::{StoreAnswer, classify};
use super::super::mnesis_port::Streams;
use super::super::saga::DurableStoreBackend;
use super::JobRefusal;
use super::codec::decode_job;
use super::keys::{JobQueueKeys, job_key};
use super::receipt::JobReceiptKey;
use crate::ports::job::JobQueueName;

/// The schema of the intake's checkpoint, which stores a position and no state.
pub(super) const INTAKE_SCHEMA: NonZeroU32 = NonZeroU32::MIN;

/// Long enough for a slow store to answer. Another process's open transaction can hold the
/// readable head for as long as it lives, and this wait holds the Entity's mailbox.
const HEAD_PATIENCE: Duration = Duration::from_millis(1_500);
const CHECKPOINT_PATIENCE: Duration = Duration::from_millis(200);
const CHECKPOINT_WAITS: [Duration; 4] = [
    Duration::from_millis(10),
    Duration::from_millis(20),
    Duration::from_millis(40),
    Duration::from_millis(80),
];

/// Why a job was not applied. Nothing was written.
#[derive(Debug)]
pub(in crate::durable) enum OwnJobStop {
    Refused(JobRefusal),
    /// A read did not run, for a passing cause.
    NotApplied(SharedError),
    /// Storage failed a read, or answered it with bytes no queue writes.
    Store(SharedError),
}

impl OwnJobStop {
    fn of_store(cause: impl StoreError) -> Self {
        match classify(&cause) {
            StoreAnswer::Repeat => Self::Refused(JobRefusal::IntakeBehind),
            StoreAnswer::Fault => Self::Store(SharedError::new(cause)),
        }
    }
}

/// Check that `queue` still runs `run`, after it absorbed every event of the calling Entity.
///
/// Every cancellation or replacement of the job is an event of that Entity. All of them lie at
/// or below the readable head, and the intake commits its rows together with its checkpoint, so
/// once the checkpoint reached the head the job's row reflects them all.
pub(in crate::durable) async fn check_own_job<Backend, Authority>(
    store: &Store<Backend>,
    streams: &Streams<Authority>,
    queue: &JobQueueName,
    run: &JobReceiptKey,
) -> Result<(), OwnJobStop>
where
    Backend: DurableStoreBackend,
    Authority: Sync,
{
    let keys = JobQueueKeys::of(queue, streams)
        .map_err(|cause| OwnJobStop::Store(SharedError::new(cause)))?;
    let Ok(answered) = timeout(HEAD_PATIENCE, store.await_readable_head()).await else {
        return Err(OwnJobStop::Refused(JobRefusal::IntakeBehind));
    };
    if let Some(head) = answered.map_err(OwnJobStop::of_store)? {
        let Ok(absorbed) = timeout(CHECKPOINT_PATIENCE, intake_reached(store, &keys, head)).await
        else {
            return Err(OwnJobStop::Refused(JobRefusal::IntakeBehind));
        };
        absorbed?;
    }
    let stored = store
        .get_entry(&keys.table, &job_key(&run.id))
        .await
        .map_err(|error| match error {
            TableError::NotApplied(cause) => OwnJobStop::NotApplied(SharedError::new(cause)),
            TableError::Store(cause) => match classify(&cause) {
                StoreAnswer::Repeat => OwnJobStop::NotApplied(SharedError::new(cause)),
                StoreAnswer::Fault => OwnJobStop::Store(SharedError::new(cause)),
            },
            unknown => OwnJobStop::Store(SharedError::new(unknown)),
        })?;
    let Some(entry) = stored else {
        return Err(OwnJobStop::Refused(JobRefusal::Superseded));
    };
    let job =
        decode_job(&entry.value).map_err(|cause| OwnJobStop::Store(SharedError::new(cause)))?;
    if job.row.runs(run.occurrence) {
        Ok(())
    } else {
        Err(OwnJobStop::Refused(JobRefusal::Superseded))
    }
}

/// Wait until the queue's stored checkpoint is at or above `head`.
async fn intake_reached<Backend: DurableStoreBackend>(
    store: &Store<Backend>,
    keys: &JobQueueKeys,
    head: <Backend as RawEventStore>::AllPosition,
) -> Result<(), OwnJobStop> {
    let mut waits = CHECKPOINT_WAITS.into_iter();
    loop {
        let hydrated =
            CheckpointStore::<Vec<u8>, <Backend as RawEventStore>::AllPosition>::hydrate_checkpoint(
                store.raw(),
                &keys.checkpoint,
                INTAKE_SCHEMA,
            )
            .await;
        match hydrated {
            Ok(CheckpointHydrated::Found { position, .. }) if position >= head => return Ok(()),
            Ok(_) => {}
            Err(cause) if classify(&cause) == StoreAnswer::Repeat => {}
            Err(cause) => return Err(OwnJobStop::Store(SharedError::new(cause))),
        }
        let Some(wait) = waits.next() else {
            return Err(OwnJobStop::Refused(JobRefusal::IntakeBehind));
        };
        sleep(wait).await;
    }
}
