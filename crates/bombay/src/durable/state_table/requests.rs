//! Admission, execution and settlement of one table's store requests.

use core::fmt;
use core::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use mnesis_store::table::{
    CommittedBatch, ExpiredCursor, ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch,
    StateTableStore, TableBatch, TableBatchesError, TableEntry, TableError, TableKey, TablePage,
    TableRange,
};
use mnesis_store::{Store, StoreError, StreamKey};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use super::{CommitTablesError, StateTableError, StateTableReadError};
use crate::durable::error_cause::SharedError;
use crate::durable::fault_escalation::{
    StoreAnswer, StoreFaultEscalation, StoreFaultMonitor, classify,
};
use crate::durable::projection::worker::panic_detail;
use crate::local::mailbox::MailboxCapacity;

#[derive(Debug, thiserror::Error)]
#[error("state table custodian dropped an admitted commit before replying")]
struct CustodianDroppedCommit;

/// The store call of a table request panicked.
#[derive(Debug, thiserror::Error)]
pub(crate) struct StateTableStorePanicked(pub(crate) Option<Arc<str>>);

impl fmt::Display for StateTableStorePanicked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Some(detail) => write!(formatter, "state table store panicked: {detail}"),
            None => formatter.write_str("state table store panicked"),
        }
    }
}

/// How many requests of one table may be admitted at once, by share.
///
/// The request channel and both concurrency gates of the table's custodian use
/// [`Self::total`], so a request that holds a slot never waits for either.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct TableCapacity {
    callers: usize,
    runner: usize,
    total: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("a table with {callers} caller slots and {running} running jobs needs too many slots")]
pub(crate) struct TableCapacityOverflow {
    pub(crate) callers: usize,
    pub(crate) running: usize,
}

impl TableCapacity {
    /// One claim batch and one scan beside one renewal or settle per running attempt.
    const RUNNER_OVERHEAD: usize = 2;

    pub(crate) const fn callers_only(max_in_flight: MailboxCapacity) -> Self {
        Self {
            callers: max_in_flight.get(),
            runner: 0,
            total: max_in_flight.get(),
        }
    }

    pub(crate) fn with_runner(
        max_in_flight: MailboxCapacity,
        max_running: NonZeroUsize,
    ) -> Result<Self, TableCapacityOverflow> {
        let callers = max_in_flight.get();
        let running = max_running.get();
        running
            .checked_add(Self::RUNNER_OVERHEAD)
            .and_then(|runner| {
                callers.checked_add(runner).map(|total| Self {
                    callers,
                    runner,
                    total,
                })
            })
            .filter(|capacity| capacity.total <= Semaphore::MAX_PERMITS)
            .ok_or(TableCapacityOverflow { callers, running })
    }

    pub(crate) const fn total(self) -> usize {
        self.total
    }
}

/// How requests for one table reach its custodian, under one share of its slots.
#[derive(Clone)]
pub(crate) struct TableRoute {
    requests: mpsc::Sender<StateTableRequest>,
    slots: Arc<Semaphore>,
    table: StreamKey,
    policy: StoreFaultEscalation,
    monitor: Arc<StoreFaultMonitor>,
    changed: Arc<Notify>,
}

/// Every slot of one table, for the custodian that ends its admission.
pub(crate) struct TableSlots {
    callers: Arc<Semaphore>,
    runner: Arc<Semaphore>,
}

impl TableSlots {
    /// Refuse every request that holds no slot yet, also one that waits for
    /// it. A request that holds one keeps it.
    pub(crate) fn close(&self) {
        self.callers.close();
        self.runner.close();
    }
}

/// A table's routes and the receiver its custodian serves.
pub(crate) struct OpenedTable {
    pub(crate) callers: TableRoute,
    /// The runner's share. A table without a runner admits nothing through it.
    pub(crate) runner: TableRoute,
    pub(crate) requests: mpsc::Receiver<StateTableRequest>,
    pub(crate) slots: TableSlots,
}

impl TableRoute {
    /// Open `table` under the family latch `monitor` and the entry's own `policy`.
    pub(crate) fn open(
        table: StreamKey,
        policy: StoreFaultEscalation,
        monitor: Arc<StoreFaultMonitor>,
        capacity: TableCapacity,
    ) -> OpenedTable {
        let (requests, receiver) = mpsc::channel(capacity.total);
        let slots = TableSlots {
            callers: Arc::new(Semaphore::new(capacity.callers)),
            runner: Arc::new(Semaphore::new(capacity.runner)),
        };
        let callers = Self {
            requests,
            slots: Arc::clone(&slots.callers),
            table,
            policy,
            monitor,
            changed: Arc::new(Notify::new()),
        };
        OpenedTable {
            runner: Self {
                slots: Arc::clone(&slots.runner),
                ..callers.clone()
            },
            callers,
            requests: receiver,
            slots,
        }
    }

    /// The route to `table` of the same store, through this table's custodian and slots.
    pub(crate) fn to(&self, table: StreamKey) -> Self {
        Self {
            table,
            changed: Arc::new(Notify::new()),
            ..self.clone()
        }
    }

    pub(crate) const fn table(&self) -> &StreamKey {
        &self.table
    }

    /// Woken after every commit that changed this table.
    pub(crate) const fn changed(&self) -> &Arc<Notify> {
        &self.changed
    }

    pub(crate) fn shares_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.monitor, &other.monitor)
    }

    /// Wait for a slot. `None` means the table no longer admits requests.
    async fn admit(&self) -> Option<TableAdmission> {
        let permit = Arc::clone(&self.slots).acquire_owned().await.ok()?;
        Some(TableAdmission {
            table: self.table.clone(),
            policy: self.policy,
            changed: Arc::clone(&self.changed),
            _slot: permit,
        })
    }

    async fn read(&self, query: TableQuery) -> Result<TableRows, StateTableReadError> {
        let Some(admission) = self.admit().await else {
            return Err(StateTableReadError::Stopped);
        };
        let (reply, answer) = oneshot::channel();
        let request = StateTableRequest {
            operation: TableOperation::Read { admission, query },
            reply: PendingReply::Read(reply),
        };
        if self.requests.send(request).await.is_err() {
            return Err(StateTableReadError::Stopped);
        }
        // A read changes nothing, so a reply that never came means only that the
        // custodian stopped.
        answer.await.unwrap_or(Err(StateTableReadError::Stopped))
    }

    pub(crate) async fn get(
        &self,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, StateTableReadError> {
        match self.read(TableQuery::Get { key: key.clone() }).await? {
            TableRows::Entry(entry) => Ok(entry),
            TableRows::Page(_) | TableRows::Expired(_) | TableRows::Tick(_) => {
                Err(StateTableReadError::Stopped)
            }
        }
    }

    pub(crate) async fn scan(
        &self,
        range: TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, StateTableReadError> {
        match self.read(TableQuery::Scan { range, limit }).await? {
            TableRows::Page(page) => Ok(page),
            TableRows::Entry(_) | TableRows::Expired(_) | TableRows::Tick(_) => {
                Err(StateTableReadError::Stopped)
            }
        }
    }

    pub(crate) async fn scan_expired(
        &self,
        as_of: ExpiryTick,
        after: Option<ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, StateTableReadError> {
        let query = TableQuery::ScanExpired {
            as_of,
            after,
            limit,
        };
        match self.read(query).await? {
            TableRows::Expired(page) => Ok(page),
            TableRows::Entry(_) | TableRows::Page(_) | TableRows::Tick(_) => {
                Err(StateTableReadError::Stopped)
            }
        }
    }

    /// What the store's clock reads now, or `None` when the store cannot read it without
    /// storage I/O. The custodian answers from the store it holds: no row is read.
    pub(crate) async fn current_store_tick(
        &self,
    ) -> Result<Option<ExpiryTick>, StateTableReadError> {
        match self.read(TableQuery::StoreTick).await? {
            TableRows::Tick(tick) => Ok(tick),
            TableRows::Entry(_) | TableRows::Page(_) | TableRows::Expired(_) => {
                Err(StateTableReadError::Stopped)
            }
        }
    }

    pub(crate) async fn commit(
        &self,
        batch: TableBatch,
    ) -> Result<CommittedBatch, StateTableError> {
        let change = RoutedBatch {
            route: self.clone(),
            batch,
        };
        match commit_routed(vec![change]).await {
            Ok(committed) => committed.into_iter().next().ok_or_else(|| {
                StateTableError::Uncertain(SharedError::new(CustodianDroppedCommit))
            }),
            Err(refused) => Err(StateTableError::from(refused)),
        }
    }
}

impl fmt::Debug for TableRoute {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableRoute")
            .field("table", &self.table)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

/// One batch and the table it is for.
pub(crate) struct RoutedBatch {
    pub(crate) route: TableRoute,
    pub(crate) batch: TableBatch,
}

/// Held by a commit until the store is done with it, also when its caller is gone.
pub(crate) struct CommitPresence {
    _ended: watch::Sender<()>,
}

/// Resolves once the store is done with one commit.
#[derive(Clone, Debug)]
pub(crate) struct CommitEnd {
    present: watch::Receiver<()>,
}

impl CommitPresence {
    pub(crate) fn watched() -> (Self, CommitEnd) {
        let (ended, present) = watch::channel(());
        (Self { _ended: ended }, CommitEnd { present })
    }
}

impl CommitEnd {
    /// Wait until the commit was applied or never will be.
    pub(crate) async fn reached(mut self) {
        // Nothing is ever sent: the channel closes with the commit.
        while self.present.changed().await.is_ok() {}
    }
}

/// Commit every batch or none, answering in the order given.
pub(crate) async fn commit_routed(
    changes: Vec<RoutedBatch>,
) -> Result<Vec<CommittedBatch>, CommitTablesError> {
    let (presence, _nobody_waits) = CommitPresence::watched();
    commit_present(changes, presence).await
}

/// [`commit_routed`], holding `presence` until the store is done with the commit.
pub(crate) async fn commit_present(
    changes: Vec<RoutedBatch>,
    presence: CommitPresence,
) -> Result<Vec<CommittedBatch>, CommitTablesError> {
    let Some(first) = changes.first() else {
        return Ok(Vec::new());
    };
    if changes
        .iter()
        .any(|change| !first.route.shares_store(&change.route))
    {
        return Err(CommitTablesError::DifferentStores);
    }
    let requested: Vec<StreamKey> = changes
        .iter()
        .map(|change| change.route.table.clone())
        .collect();
    let mut ordered = changes;
    // Every commit takes its slots in table-key order, so two commits over the
    // same tables cannot wait on each other.
    ordered.sort_by(|left, right| {
        left.route
            .table
            .as_bytes()
            .cmp(right.route.table.as_bytes())
    });
    if let Some(twice) = ordered
        .windows(2)
        .find(|pair| pair[0].route.table == pair[1].route.table)
    {
        return Err(CommitTablesError::DuplicateTable {
            table: twice[0].route.table.clone(),
        });
    }
    let Some(custodian) = ordered.first().map(|change| change.route.requests.clone()) else {
        return Ok(Vec::new());
    };
    let mut admitted = Vec::with_capacity(ordered.len());
    for RoutedBatch { route, batch } in ordered {
        let Some(admission) = route.admit().await else {
            return Err(CommitTablesError::Stopped);
        };
        admitted.push(AdmittedBatch { admission, batch });
    }
    admitted.sort_by_key(|change| {
        requested
            .iter()
            .position(|table| *table == change.admission.table)
    });
    let (reply, answer) = oneshot::channel();
    let request = StateTableRequest {
        operation: TableOperation::Commit {
            changes: admitted,
            presence,
        },
        reply: PendingReply::Write(reply),
    };
    if custodian.send(request).await.is_err() {
        return Err(CommitTablesError::Stopped);
    }
    answer.await.unwrap_or_else(|_dropped| {
        Err(CommitTablesError::Uncertain(SharedError::new(
            CustodianDroppedCommit,
        )))
    })
}

/// One table's share of a request, held until the request ends.
pub(crate) struct TableAdmission {
    table: StreamKey,
    /// The table's effective policy when the request was admitted.
    policy: StoreFaultEscalation,
    changed: Arc<Notify>,
    _slot: OwnedSemaphorePermit,
}

pub(crate) struct AdmittedBatch {
    admission: TableAdmission,
    batch: TableBatch,
}

pub(crate) enum TableQuery {
    Get {
        key: TableKey,
    },
    Scan {
        range: TableRange,
        limit: ScanLimit,
    },
    ScanExpired {
        as_of: ExpiryTick,
        after: Option<ExpiredCursor>,
        limit: ScanLimit,
    },
    /// The reading of the store's clock, which touches no row.
    StoreTick,
}

/// What a [`TableQuery`] of the same name returns.
pub(crate) enum TableRows {
    Entry(Option<TableEntry>),
    Page(TablePage),
    Expired(ExpiredPage),
    Tick(Option<ExpiryTick>),
}

/// The store call a request asks for.
pub(crate) enum TableOperation {
    Read {
        admission: TableAdmission,
        query: TableQuery,
    },
    Commit {
        changes: Vec<AdmittedBatch>,
        presence: CommitPresence,
    },
}

/// One admitted request on its way to the custodian.
///
/// The custodian keeps `reply` while a task runs `operation`, so a caller whose
/// task was aborted still gets a truthful answer.
pub(crate) struct StateTableRequest {
    pub(crate) operation: TableOperation,
    pub(crate) reply: PendingReply,
}

/// A request the custodian has not yet answered.
pub(crate) enum PendingReply {
    Read(oneshot::Sender<Result<TableRows, StateTableReadError>>),
    Write(oneshot::Sender<Result<Vec<CommittedBatch>, CommitTablesError>>),
}

pub(crate) enum TableAnswer {
    Read(Result<TableRows, StateTableReadError>),
    Write(Result<Vec<CommittedBatch>, CommitTablesError>),
}

impl PendingReply {
    /// Answer the caller. An answer of the other kind drops the reply, which the
    /// caller reads as the outcome of an abandoned request.
    pub(crate) fn answer(self, answer: TableAnswer) {
        match (self, answer) {
            (Self::Read(reply), TableAnswer::Read(rows)) => {
                let _caller_gone = reply.send(rows);
            }
            (Self::Write(reply), TableAnswer::Write(committed)) => {
                let _caller_gone = reply.send(committed);
            }
            (Self::Read(_), TableAnswer::Write(_)) | (Self::Write(_), TableAnswer::Read(_)) => {}
        }
    }

    /// Answer a request that was started and then abandoned: a write may have
    /// been applied, and a read changed nothing.
    pub(crate) fn abandon_started(self) {
        self.answer_stopped(|| {
            CommitTablesError::Uncertain(SharedError::new(CustodianDroppedCommit))
        });
    }

    /// Answer a request that was never started: it provably did not run.
    pub(crate) fn refuse_unstarted(self) {
        self.answer_stopped(|| CommitTablesError::Stopped);
    }

    fn answer_stopped(self, write: impl FnOnce() -> CommitTablesError) {
        match self {
            Self::Read(reply) => {
                let _caller_gone = reply.send(Err(StateTableReadError::Stopped));
            }
            Self::Write(reply) => {
                let _caller_gone = reply.send(Err(write()));
            }
        }
    }
}

/// The outcome of one store call.
pub(crate) struct ExecutedOperation {
    pub(crate) answer: TableAnswer,
    /// Why the custodian must retire as failed, when the store call panicked.
    pub(crate) panicked: Option<SharedError>,
}

/// Run `operation` against `store`, reporting a storage fault to `monitor` once
/// under the strictest policy of the tables it touches.
pub(crate) async fn execute<Backend>(
    store: Store<Backend>,
    monitor: Arc<StoreFaultMonitor>,
    operation: TableOperation,
) -> ExecutedOperation
where
    Backend: StateTableStore + 'static,
{
    match operation {
        TableOperation::Read { admission, query } => {
            let ran = AssertUnwindSafe(run_query(&store, &admission.table, query))
                .catch_unwind()
                .await;
            let (rows, panicked) = match ran {
                Ok(Ok(rows)) => (Ok(rows), None),
                Ok(Err(cause)) => (Err(StateTableReadError::from_store(cause)), None),
                Err(payload) => {
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    (Err(StateTableReadError::Store(cause.clone())), Some(cause))
                }
            };
            if matches!(rows, Err(StateTableReadError::Store(_))) {
                let _reaction = monitor.report(admission.policy);
            }
            ExecutedOperation {
                answer: TableAnswer::Read(rows),
                panicked,
            }
        }
        TableOperation::Commit {
            changes,
            presence: _until_the_store_is_done,
        } => {
            let batches: Vec<ScopedTableBatch<'_>> = changes
                .iter()
                .map(|change| ScopedTableBatch {
                    table: &change.admission.table,
                    batch: &change.batch,
                })
                .collect();
            let ran = AssertUnwindSafe(store.commit_table_batches(&batches))
                .catch_unwind()
                .await;
            let (committed, panicked) = match ran {
                Ok(Ok(committed)) => (Ok(committed), None),
                Ok(Err(cause)) => (Err(CommitTablesError::from_store(cause)), None),
                Err(payload) => {
                    let cause = SharedError::new(StateTableStorePanicked(panic_detail(&*payload)));
                    (
                        Err(CommitTablesError::Uncertain(cause.clone())),
                        Some(cause),
                    )
                }
            };
            settle_commit(&changes, &committed, &monitor);
            ExecutedOperation {
                answer: TableAnswer::Write(committed),
                panicked,
            }
        }
    }
}

fn settle_commit(
    changes: &[AdmittedBatch],
    committed: &Result<Vec<CommittedBatch>, CommitTablesError>,
    monitor: &StoreFaultMonitor,
) {
    match committed {
        Ok(_) => {
            for change in changes {
                change.admission.changed.notify_one();
            }
        }
        Err(CommitTablesError::Uncertain(_)) => {
            let policy = changes.iter().map(|change| change.admission.policy).fold(
                StoreFaultEscalation::ReturnErrorOnly,
                StoreFaultEscalation::strictest,
            );
            let _reaction = monitor.report(policy);
        }
        Err(_) => {}
    }
}

async fn run_query<Backend: StateTableStore>(
    store: &Store<Backend>,
    table: &StreamKey,
    query: TableQuery,
) -> Result<TableRows, TableError<Backend::Error>> {
    match query {
        TableQuery::Get { key } => store.get_entry(table, &key).await.map(TableRows::Entry),
        TableQuery::Scan { range, limit } => store
            .scan_entries(table, &range, limit)
            .await
            .map(TableRows::Page),
        TableQuery::ScanExpired {
            as_of,
            after,
            limit,
        } => store
            .scan_expired_entries(table, as_of, after.as_ref(), limit)
            .await
            .map(TableRows::Expired),
        TableQuery::StoreTick => Ok(TableRows::Tick(store.current_store_tick())),
    }
}

impl StateTableReadError {
    pub(crate) fn from_store<E: StoreError>(error: TableError<E>) -> Self {
        match error {
            TableError::Rejected(rejection) => Self::Rejected(rejection),
            TableError::NotApplied(cause) => Self::NotApplied(SharedError::new(cause)),
            TableError::Store(cause) => match classify(&cause) {
                StoreAnswer::Repeat => Self::NotApplied(SharedError::new(cause)),
                StoreAnswer::Fault => Self::Store(SharedError::new(cause)),
            },
            unknown => Self::Store(SharedError::new(unknown)),
        }
    }
}

impl CommitTablesError {
    pub(crate) fn from_store<E: StoreError>(error: TableBatchesError<E>) -> Self {
        match error {
            TableBatchesError::DuplicateTable { table } => Self::DuplicateTable { table },
            TableBatchesError::TableRejected { table, rejection } => {
                Self::Rejected { table, rejection }
            }
            TableBatchesError::NotApplied(cause) => Self::NotApplied(SharedError::new(cause)),
            TableBatchesError::Store(cause) => match classify(&cause) {
                StoreAnswer::Repeat => Self::NotApplied(SharedError::new(cause)),
                StoreAnswer::Fault => Self::Uncertain(SharedError::new(cause)),
            },
            unknown => Self::Uncertain(SharedError::new(unknown)),
        }
    }
}
