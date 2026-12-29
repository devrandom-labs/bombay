//! Configuration of one hosted queue ([`OpenApp::job_queue`](crate::OpenApp::job_queue)).

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use std::sync::Arc;

use mnesis::EventOf;
use mnesis_store::Store;
use mnesis_store::table::{MAX_TABLE_ID_LEN, ScanLimit, ScanLimitError, StateTableStore};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::super::Hosted;
use super::super::entities::Entities;
use super::super::fault_escalation::StoreFaultEscalation;
use super::super::follow::{DrainWindow, process_seed};
use super::super::mnesis_port::Streams;
use super::super::namespace::StreamAddressing;
use super::super::saga::DurableStoreBackend;
use super::super::state_table::{TableCapacity, TableCapacityOverflow, TableRoute};
use super::attempt::AttemptContext;
use super::codec::OlderPayloadDecoder;
use super::intake::{IntakePlan, IntakeStart, JobIntakeSource};
use super::keys::JobQueueKeys;
use super::queue::{JobQueue, QueueAccess};
use super::runner::JobRunner;
use super::sources::{FedBy, FedStreams, JobSource, JobSources};
use crate::domain::auth::IdentityNameError;
use crate::domain::durable::KeyBudget;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::identity::ProtocolName;
use crate::ports::job::{
    JobNameError, JobQueueSchema, JobTimings, JobWorker, PersistentClock, RetryPolicy,
};

/// Attempts running at once in one process unless
/// [`JobQueueHosting::max_running`] says otherwise.
const DEFAULT_MAX_RUNNING: NonZeroUsize = NonZeroUsize::MIN.saturating_add(15);

/// Configuration of one queue for [`OpenApp::job_queue`](crate::OpenApp::job_queue).
///
/// The queue's rows, its workers' claims and its intake's checkpoint live in the
/// application's store. Every process that hosts the queue runs jobs of it.
pub struct JobQueueHosting<Q: JobQueueSchema, Worker, Sources = ()> {
    worker: Worker,
    timings: JobTimings,
    sources: Sources,
    intake_start: Option<IntakeStart>,
    max_running: NonZeroUsize,
    retry: RetryPolicy,
    clock: PersistentClock,
    fault_escalation: Option<StoreFaultEscalation>,
    decode_older: Option<OlderPayloadDecoder<Q::Payload>>,
    schema: PhantomData<fn() -> Q>,
}

impl<Q: JobQueueSchema, Worker: JobWorker<Q>> JobQueueHosting<Q, Worker> {
    /// Run the jobs of `Q` with `worker`.
    #[must_use]
    pub fn new(worker: Worker, timings: JobTimings) -> Self {
        Self {
            worker,
            timings,
            sources: (),
            intake_start: None,
            max_running: DEFAULT_MAX_RUNNING,
            retry: RetryPolicy::standard(),
            clock: PersistentClock::system(),
            fault_escalation: None,
            decode_older: None,
            schema: PhantomData,
        }
    }
}

impl<Q: JobQueueSchema, Worker, Sources> JobQueueHosting<Q, Worker, Sources> {
    /// Feed this queue from the events of the hosted aggregate `entities` addresses.
    #[must_use]
    pub fn fed_by<A, Access, Source>(
        self,
        entities: &Entities<A, Access>,
        source: Source,
    ) -> JobQueueHosting<Q, Worker, (FedBy<A, Source>, Sources)>
    where
        A: Hosted,
        Source: JobSource<Q, Event = EventOf<A>>,
    {
        self.with_source(FedBy::new(
            FedStreams::Hosted(entities.addressing().clone()),
            source,
        ))
    }

    /// Feed this queue from the events of aggregate `A`, which is hosted under `family`
    /// after the queue.
    pub(crate) fn fed_by_family<A, Source>(
        self,
        family: ProtocolName,
        source: Source,
    ) -> JobQueueHosting<Q, Worker, (FedBy<A, Source>, Sources)>
    where
        A: Hosted,
        Source: JobSource<Q, Event = EventOf<A>>,
    {
        self.with_source(FedBy::new(FedStreams::Family(family), source))
    }

    fn with_source<A, Source>(
        self,
        source: FedBy<A, Source>,
    ) -> JobQueueHosting<Q, Worker, (FedBy<A, Source>, Sources)> {
        JobQueueHosting {
            worker: self.worker,
            timings: self.timings,
            sources: (source, self.sources),
            intake_start: self.intake_start,
            max_running: self.max_running,
            retry: self.retry,
            clock: self.clock,
            fault_escalation: self.fault_escalation,
            decode_older: self.decode_older,
            schema: PhantomData,
        }
    }

    /// Say what the first start does about events already in the log.
    ///
    /// It is required when the queue has sources and the log is not empty the first time
    /// the queue starts, and ignored once the store holds a checkpoint for it.
    #[must_use]
    pub const fn intake_start(mut self, start: IntakeStart) -> Self {
        self.intake_start = Some(start);
        self
    }

    /// Bound the attempts running at once in this process. The default is 16.
    #[must_use]
    pub const fn max_running(mut self, limit: NonZeroUsize) -> Self {
        self.max_running = limit;
        self
    }

    /// The retry policy of every draft that sets none.
    #[must_use]
    pub const fn retry(mut self, policy: RetryPolicy) -> Self {
        self.retry = policy;
        self
    }

    /// Read the time from `clock` instead of from the operating system.
    #[must_use]
    pub fn clock(mut self, clock: PersistentClock) -> Self {
        self.clock = clock;
        self
    }

    /// React to a storage fault of this queue by `policy` instead of by the store's own.
    #[must_use]
    pub const fn fault_escalation(mut self, policy: StoreFaultEscalation) -> Self {
        self.fault_escalation = Some(policy);
        self
    }

    /// Upcast payloads written by earlier [`JobQueueSchema::SCHEMA_VERSION`]s
    /// (`from_version < Q::SCHEMA_VERSION`) using `upcast` (see
    /// [`decode_job_payload`](super::decode_job_payload)).
    ///
    /// Without a custom hook, earlier versions decode directly as `Q::Payload`
    /// (for example via `#[serde(default)]` additive fields), and return `None`
    /// (`DiscardReason::Undecodable`) only when deserialization fails.
    #[must_use]
    pub fn decode_older(mut self, upcast: OlderPayloadDecoder<Q::Payload>) -> Self {
        self.decode_older = Some(upcast);
        self
    }

    pub(crate) const fn configured_fault_escalation(&self) -> Option<StoreFaultEscalation> {
        self.fault_escalation
    }

    /// The slots of the queue's table: the callers' share and the runner's own.
    pub(crate) fn table_capacity(
        &self,
        callers: MailboxCapacity,
    ) -> Result<TableCapacity, TableCapacityOverflow> {
        TableCapacity::with_runner(callers, self.max_running)
    }
}

impl<Q, Worker, Sources> JobQueueHosting<Q, Worker, Sources>
where
    Q: JobQueueSchema<Payload: Serialize + DeserializeOwned>,
    Worker: JobWorker<Q>,
{
    pub(crate) fn open<Backend, Codec, Authority>(
        self,
        context: JobQueueContext<'_, Backend, Codec, Authority>,
    ) -> Result<OpenedJobQueue<Q, Worker, Sources, Backend, Codec>, InvalidJobQueue>
    where
        Backend: DurableStoreBackend,
        Sources: JobSources<Q, Codec>,
    {
        let JobQueueContext {
            store,
            codec,
            streams,
            keys,
            callers,
            runner,
            drain,
        } = context;
        let partitions = self.sources.partitions(streams);
        if let Some(partition) = shared_partition(&partitions) {
            return Err(InvalidJobQueue::SharedSource {
                partition: format!("{partition:?}").into_boxed_str(),
            });
        }
        let budget = KeyBudget::new(store.point_lock_keys());
        let page = ScanLimit::new(budget.get().get())?;
        let access = QueueAccess {
            name: keys.name,
            table: callers,
            retry: self.retry,
            clock: self.clock,
        };
        let runner = JobRunner::new(
            AttemptContext {
                access: QueueAccess {
                    table: runner,
                    ..access.clone()
                },
                timings: self.timings,
                worker: self.worker,
                decode_older: self.decode_older,
                schema: PhantomData,
            },
            self.max_running,
            budget,
            page,
            drain,
        );
        let intake = JobIntakeSource {
            store,
            checkpoint: keys.checkpoint,
            start: self.intake_start,
            plan: IntakePlan {
                access: access.clone(),
                codec,
                sources: self.sources,
                partitions,
                budget,
                seed: process_seed(),
                schema: PhantomData,
            },
        };
        Ok(OpenedJobQueue {
            queue: JobQueue::new(access),
            intake,
            runner,
        })
    }
}

/// The first partition that two sources read.
fn shared_partition(partitions: &[StreamAddressing]) -> Option<&StreamAddressing> {
    partitions
        .iter()
        .enumerate()
        .find(|(position, partition)| {
            partitions
                .iter()
                .take(*position)
                .any(|other| other == *partition)
        })
        .map(|(_, partition)| partition)
}

impl<Q: JobQueueSchema, Worker, Sources> fmt::Debug for JobQueueHosting<Q, Worker, Sources> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JobQueueHosting")
            .field("queue", &Q::NAME)
            .field("worker", &type_name::<Worker>())
            .field("timings", &self.timings)
            .field("intake_start", &self.intake_start)
            .field("max_running", &self.max_running)
            .field("retry", &self.retry)
            .field("fault_escalation", &self.fault_escalation)
            .finish_non_exhaustive()
    }
}

/// What the application gives a queue it starts.
pub(crate) struct JobQueueContext<'app, Backend, Codec, Authority> {
    pub(crate) store: Store<Backend>,
    pub(crate) codec: Arc<Codec>,
    pub(crate) streams: &'app Streams<Authority>,
    pub(crate) keys: JobQueueKeys,
    pub(crate) callers: TableRoute,
    /// The runner's own share of the table's slots, so that callers cannot delay a renewal.
    pub(crate) runner: TableRoute,
    /// How long the running jobs may finish once the runner is stopped.
    pub(crate) drain: DrainWindow,
}

/// The parts of a started queue.
pub(crate) struct OpenedJobQueue<Q: JobQueueSchema, Worker, Sources, Backend, Codec> {
    pub(crate) queue: JobQueue<Q>,
    pub(crate) intake: JobIntakeSource<Q, Sources, Backend, Codec>,
    pub(crate) runner: JobRunner<Q, Worker>,
}

/// Why a queue cannot be hosted as it is configured.
#[derive(Debug, thiserror::Error)]
pub enum InvalidJobQueue {
    #[error("`{raw}` is not a job queue name: {cause}")]
    Name {
        raw: &'static str,
        #[source]
        cause: JobNameError,
    },
    #[error("the job queue's name is not a durable identity: {0:?}")]
    Identity(IdentityNameError),
    #[error("the job queue's table key of {actual} bytes exceeds {MAX_TABLE_ID_LEN}")]
    TableKeyTooLong { actual: usize },
    #[error("two sources of the job queue read the same events, those of {partition}")]
    SharedSource { partition: Box<str> },
    #[error("the job queue's page size is not valid: {0}")]
    Page(#[from] ScanLimitError),
}
