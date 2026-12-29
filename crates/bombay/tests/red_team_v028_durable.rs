//! Adversarial Red-Team verification suite for `bombay-rs v0.28.0` durable engines.
//!
//! Structure:
//! - Section A: Zero-shared-code `proptest` reference models for `JobQueue` and
//!   `DurableState` (`InMemoryStore` 256 cases + `FjallStore` crash-reopen 64 cases).
//! - Section B: `bombay_test_support::assert_cancellation_safe` poll-by-poll drop torture
//!   across `JobQueue::enqueue`, `StateEntityRef::ask`, `StateTable::commit`, and
//!   `StateTable::scan_expired`.
//! - Section C: Deterministic `red_witness_trap_*` witnesses covering all 8 durable traps.
#![cfg(feature = "durable")]

#[cfg(feature = "remote")]
mod network_support;

// =============================================================================
// Instrumented Fault-Injecting Store Fixture (Public Trait Wrapper Only)
// =============================================================================

mod fault_store {
    use core::future::Future;
    use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use core::time::Duration;
    use std::collections::VecDeque;
    use std::sync::{Arc, Weak};

    use bombay::durable::DurableStoreBackend;
    use futures_util::TryStreamExt;
    use futures_util::stream::MapErr;
    use mnesis::{Id, Version};
    use mnesis_store::checkpoint::{
        CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
    };
    use mnesis_store::inbox::{
        AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
        GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead,
        PolicyRevision, PolicyValue,
    };
    use mnesis_store::state::{Hydrated, SnapshotStore};
    use mnesis_store::table::{
        AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
        ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
        TableBatchesError, TableEntry, TableError, TableKey, TablePage, TableRange,
    };
    use mnesis_store::{
        AllWatermarkStore, AppendError, ErrorProvenance, PendingBatch, RawEventStore, Store,
        StoreError, StreamKey, WakeSource,
    };
    use parking_lot::Mutex;
    use tokio::sync::{Notify, watch};
    use tokio::time::sleep;

    /// Synthetic error returned by [`InstrumentedStore`].
    #[derive(Debug, thiserror::Error)]
    pub(crate) enum ProbeError<Cause> {
        #[error("transient store refusal (provenance = NotApplied)")]
        TransientNotApplied,
        #[error("commit outcome unknown (provenance = Store)")]
        CommitUnknown,
        #[error("inner store failed")]
        Inner(#[source] Cause),
    }

    impl<Cause: StoreError> StoreError for ProbeError<Cause> {
        fn provenance(&self) -> ErrorProvenance {
            match self {
                Self::TransientNotApplied => ErrorProvenance::NotApplied,
                Self::CommitUnknown => ErrorProvenance::Store,
                Self::Inner(cause) => cause.provenance(),
            }
        }
    }

    /// Fault mode for table reads/scans and commits.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(crate) enum TableFault {
        /// Compliant `::NotApplied(TransientNotApplied)` variant.
        NotAppliedVariant,
        /// `::Store(TransientNotApplied)` where `provenance() == ErrorProvenance::NotApplied`.
        StoreVariantWithNotAppliedProvenance,
        /// Apply the commit, then drop the acknowledgement (`CommitUnknown`).
        CommitUnknownLostAnswer,
        /// Drop the commit before applying (`CommitUnknown`).
        CommitUnknownLostWrite,
        /// Rewrite dependent rows on secondary tables (`tables[1..]`) so a job-table `Conflict` fires.
        OutraceSecondaryTables,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum GateState {
        Open,
        Held,
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct RecordedBatch {
        pub(crate) table: StreamKey,
        pub(crate) conditions: Vec<ExpectedEntry>,
    }

    struct ProbeInner {
        scan_expired_calls: AtomicUsize,
        table_write_calls: AtomicUsize,
        checkpoint_commits: AtomicUsize,
        tables: Mutex<Vec<StreamKey>>,
        recorded_batches: Mutex<Vec<RecordedBatch>>,
        scan_expired_faults: Mutex<VecDeque<TableFault>>,
        commit_table_faults: Mutex<VecDeque<TableFault>>,
        checkpoint_table_faults: Mutex<VecDeque<TableFault>>,
        head_delays: Mutex<VecDeque<Duration>>,
        checkpoint_delay: Mutex<Option<Duration>>,
        intake_gate: watch::Sender<GateState>,
        get_entry_hold_after_conflict: AtomicBool,
        get_entry_gate: watch::Sender<GateState>,
        get_entry_entered: Arc<Notify>,
        step_yield_enabled: AtomicBool,
        point_lock_keys_override: Mutex<Option<NonZeroUsize>>,
    }

    /// Control handle for [`InstrumentedStore`].
    #[derive(Clone)]
    pub(crate) struct StoreProbe {
        inner: Arc<ProbeInner>,
    }

    impl StoreProbe {
        fn new() -> Self {
            Self {
                inner: Arc::new(ProbeInner {
                    scan_expired_calls: AtomicUsize::new(0),
                    table_write_calls: AtomicUsize::new(0),
                    checkpoint_commits: AtomicUsize::new(0),
                    tables: Mutex::new(Vec::new()),
                    recorded_batches: Mutex::new(Vec::new()),
                    scan_expired_faults: Mutex::new(VecDeque::new()),
                    commit_table_faults: Mutex::new(VecDeque::new()),
                    checkpoint_table_faults: Mutex::new(VecDeque::new()),
                    head_delays: Mutex::new(VecDeque::new()),
                    checkpoint_delay: Mutex::new(None),
                    intake_gate: watch::Sender::new(GateState::Open),
                    get_entry_hold_after_conflict: AtomicBool::new(false),
                    get_entry_gate: watch::Sender::new(GateState::Open),
                    get_entry_entered: Arc::new(Notify::new()),
                    step_yield_enabled: AtomicBool::new(false),
                    point_lock_keys_override: Mutex::new(None),
                }),
            }
        }

        pub(crate) fn scan_expired_calls(&self) -> usize {
            self.inner.scan_expired_calls.load(Ordering::Acquire)
        }

        pub(crate) fn table_write_calls(&self) -> usize {
            self.inner.table_write_calls.load(Ordering::Acquire)
        }

        pub(crate) fn checkpoint_commits(&self) -> usize {
            self.inner.checkpoint_commits.load(Ordering::Acquire)
        }

        pub(crate) fn push_scan_expired_fault(&self, fault: TableFault) {
            self.inner.scan_expired_faults.lock().push_back(fault);
        }

        pub(crate) fn push_commit_table_fault(&self, fault: TableFault) {
            self.inner.commit_table_faults.lock().push_back(fault);
        }

        pub(crate) fn push_checkpoint_table_fault(&self, fault: TableFault) {
            self.inner.checkpoint_table_faults.lock().push_back(fault);
        }

        pub(crate) fn push_head_delay(&self, delay: Duration) {
            self.inner.head_delays.lock().push_back(delay);
        }

        pub(crate) fn set_checkpoint_delay(&self, delay: Option<Duration>) {
            *self.inner.checkpoint_delay.lock() = delay;
        }

        pub(crate) fn hold_intake(&self) {
            self.inner.intake_gate.send_replace(GateState::Held);
        }

        pub(crate) fn release_intake(&self) {
            self.inner.intake_gate.send_replace(GateState::Open);
        }

        pub(crate) fn arm_get_entry_hold_after_conflict(&self) {
            self.inner.get_entry_gate.send_replace(GateState::Held);
            self.inner
                .get_entry_hold_after_conflict
                .store(true, Ordering::Release);
        }

        pub(crate) fn release_get_entry(&self) {
            self.inner
                .get_entry_hold_after_conflict
                .store(false, Ordering::Release);
            self.inner.get_entry_gate.send_replace(GateState::Open);
        }

        pub(crate) fn get_entry_entered(&self) -> Arc<Notify> {
            Arc::clone(&self.inner.get_entry_entered)
        }

        pub(crate) fn set_step_yield(&self, enabled: bool) {
            self.inner
                .step_yield_enabled
                .store(enabled, Ordering::Release);
        }

        pub(crate) fn set_point_lock_keys(&self, limit: Option<NonZeroUsize>) {
            *self.inner.point_lock_keys_override.lock() = limit;
        }

        pub(crate) fn take_recorded_batches(&self) -> Vec<RecordedBatch> {
            core::mem::take(&mut *self.inner.recorded_batches.lock())
        }

        pub(crate) fn table_named(&self, fragment: &str) -> Option<StreamKey> {
            self.inner
                .tables
                .lock()
                .iter()
                .find(|key| {
                    key.as_bytes()
                        .windows(fragment.len())
                        .any(|window| window == fragment.as_bytes())
                })
                .cloned()
        }

        fn record_table(&self, key: &[u8]) {
            let mut known = self.inner.tables.lock();
            if known.iter().all(|item| item.as_bytes() != key) {
                known.push(StreamKey::from_slice(key));
            }
        }
    }

    async fn wait_gate(gate: &watch::Sender<GateState>) {
        let mut rx = gate.subscribe();
        let _open = rx.wait_for(|state| *state == GateState::Open).await;
    }

    /// Public-trait decorating store for adversarial durable tests.
    pub(crate) struct InstrumentedStore<Backend> {
        inner: Store<Backend>,
        probe: StoreProbe,
        _alive: Arc<()>,
    }

    impl<Backend: DurableStoreBackend> InstrumentedStore<Backend> {
        pub(crate) fn wrap(inner: Store<Backend>) -> (Store<Self>, StoreProbe) {
            let (store, probe, _weak) = Self::wrap_tracked(inner);
            (store, probe)
        }

        pub(crate) fn wrap_tracked(inner: Store<Backend>) -> (Store<Self>, StoreProbe, Weak<()>) {
            let probe = StoreProbe::new();
            let alive = Arc::new(());
            let weak = Arc::downgrade(&alive);
            let store = Self {
                inner,
                probe: probe.clone(),
                _alive: alive,
            };
            (Store::new(store), probe, weak)
        }

        async fn outrace(&self, table: &StreamKey, batch: &TableBatch) {
            for condition in batch.conditions() {
                let stored = self
                    .inner
                    .raw()
                    .get_entry(table, &condition.key)
                    .await
                    .expect("inner store reads entry for outrace");
                if let Some(entry) = stored {
                    let mut rewrite = TableBatch::builder();
                    rewrite.put(entry.key, entry.value, entry.expires_at);
                    let built = rewrite.build().expect("single rewrite builds");
                    self.inner
                        .raw()
                        .commit_table_batch(table, &built)
                        .await
                        .expect("inner store commits outrace");
                }
            }
        }

        async fn maybe_yield(&self) {
            if self.probe.inner.step_yield_enabled.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        }
    }

    type TableCause<B> = <B as StateTableStore>::Error;
    type EventCause<B> = <B as RawEventStore>::Error;
    type MapEventErr<B> = fn(EventCause<B>) -> ProbeError<EventCause<B>>;

    fn map_table_err<E: StoreError>(error: TableError<E>) -> TableError<ProbeError<E>> {
        match error {
            TableError::Rejected(rejection) => TableError::Rejected(rejection),
            TableError::NotApplied(cause) => TableError::NotApplied(ProbeError::Inner(cause)),
            TableError::Store(cause) => TableError::Store(ProbeError::Inner(cause)),
            other => panic!("unexpected inner TableError variant: {other}"),
        }
    }

    fn map_batches_err<E: StoreError>(
        error: TableBatchesError<E>,
    ) -> TableBatchesError<ProbeError<E>> {
        match error {
            TableBatchesError::DuplicateTable { table } => {
                TableBatchesError::DuplicateTable { table }
            }
            TableBatchesError::TableRejected { table, rejection } => {
                TableBatchesError::TableRejected { table, rejection }
            }
            TableBatchesError::NotApplied(cause) => {
                TableBatchesError::NotApplied(ProbeError::Inner(cause))
            }
            TableBatchesError::Store(cause) => TableBatchesError::Store(ProbeError::Inner(cause)),
            other => panic!("unexpected inner TableBatchesError variant: {other}"),
        }
    }

    fn map_checkpoint_err<E: StoreError>(
        error: CheckpointError<E>,
    ) -> CheckpointError<ProbeError<E>> {
        match error {
            CheckpointError::Rejected(rejection) => CheckpointError::Rejected(rejection),
            CheckpointError::NotApplied(cause) => {
                CheckpointError::NotApplied(ProbeError::Inner(cause))
            }
            CheckpointError::Store(cause) => CheckpointError::Store(ProbeError::Inner(cause)),
            other => panic!("unexpected inner CheckpointError variant: {other}"),
        }
    }

    fn map_append_err<E: StoreError>(error: AppendError<E>) -> AppendError<ProbeError<E>> {
        match error {
            AppendError::Conflict {
                stream_id,
                expected,
                actual,
            } => AppendError::Conflict {
                stream_id,
                expected,
                actual,
            },
            AppendError::NotApplied(cause) => AppendError::NotApplied(ProbeError::Inner(cause)),
            AppendError::Store(cause) => AppendError::Store(ProbeError::Inner(cause)),
            other => panic!("unexpected inner AppendError variant: {other}"),
        }
    }

    fn map_inbox_err<E: StoreError>(error: InboxError<E>) -> InboxError<ProbeError<E>> {
        match error {
            InboxError::NotApplied(cause) => InboxError::NotApplied(ProbeError::Inner(cause)),
            InboxError::Store(cause) => InboxError::Store(ProbeError::Inner(cause)),
            other => panic!("unexpected inner InboxError variant: {other}"),
        }
    }

    impl<Backend: DurableStoreBackend> StateTableStore for InstrumentedStore<Backend> {
        type Error = ProbeError<TableCause<Backend>>;

        async fn get_entry(
            &self,
            table: &impl Id,
            key: &TableKey,
        ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
            self.probe.record_table(table.as_ref());
            self.maybe_yield().await;
            if self
                .probe
                .inner
                .get_entry_hold_after_conflict
                .load(Ordering::Acquire)
            {
                self.probe.inner.get_entry_entered.notify_waiters();
                wait_gate(&self.probe.inner.get_entry_gate).await;
            }
            self.inner
                .raw()
                .get_entry(table, key)
                .await
                .map_err(map_table_err)
        }

        async fn scan_entries(
            &self,
            table: &impl Id,
            range: &TableRange,
            limit: ScanLimit,
        ) -> Result<TablePage, TableError<Self::Error>> {
            self.probe.record_table(table.as_ref());
            self.maybe_yield().await;
            self.inner
                .raw()
                .scan_entries(table, range, limit)
                .await
                .map_err(map_table_err)
        }

        async fn scan_expired_entries(
            &self,
            table: &impl Id,
            as_of: ExpiryTick,
            after: Option<&ExpiredCursor>,
            limit: ScanLimit,
        ) -> Result<ExpiredPage, TableError<Self::Error>> {
            self.probe.record_table(table.as_ref());
            self.probe
                .inner
                .scan_expired_calls
                .fetch_add(1, Ordering::AcqRel);
            self.maybe_yield().await;
            let fault = self.probe.inner.scan_expired_faults.lock().pop_front();
            match fault {
                Some(TableFault::NotAppliedVariant) => {
                    return Err(TableError::NotApplied(ProbeError::TransientNotApplied));
                }
                Some(TableFault::StoreVariantWithNotAppliedProvenance) => {
                    return Err(TableError::Store(ProbeError::TransientNotApplied));
                }
                Some(
                    TableFault::OutraceSecondaryTables
                    | TableFault::CommitUnknownLostAnswer
                    | TableFault::CommitUnknownLostWrite,
                )
                | None => {}
            }
            self.inner
                .raw()
                .scan_expired_entries(table, as_of, after, limit)
                .await
                .map_err(map_table_err)
        }

        async fn commit_table_batch(
            &self,
            table: &impl Id,
            batch: &TableBatch,
        ) -> Result<CommittedBatch, TableError<Self::Error>> {
            let key = StreamKey::from_slice(table.as_ref());
            let scoped = [ScopedTableBatch { table: &key, batch }];
            match self.commit_table_batches(&scoped).await {
                Ok(committed) => Ok(committed
                    .into_iter()
                    .next()
                    .expect("single table commit returns one result")),
                Err(TableBatchesError::TableRejected { rejection, .. }) => {
                    Err(TableError::Rejected(rejection))
                }
                Err(TableBatchesError::NotApplied(cause)) => Err(TableError::NotApplied(cause)),
                Err(TableBatchesError::Store(cause)) => Err(TableError::Store(cause)),
                Err(other) => panic!("unexpected commit_table_batches error: {other}"),
            }
        }

        async fn commit_table_batches(
            &self,
            tables: &[ScopedTableBatch<'_>],
        ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
            for scoped in tables {
                self.probe.record_table(scoped.table.as_bytes());
            }
            self.probe
                .inner
                .table_write_calls
                .fetch_add(1, Ordering::AcqRel);
            self.maybe_yield().await;
            {
                let mut recorded = self.probe.inner.recorded_batches.lock();
                for scoped in tables {
                    recorded.push(RecordedBatch {
                        table: scoped.table.clone(),
                        conditions: scoped
                            .batch
                            .conditions()
                            .iter()
                            .map(|cond| cond.expected)
                            .collect(),
                    });
                }
            }
            let fault = self.probe.inner.commit_table_faults.lock().pop_front();
            match fault {
                Some(TableFault::NotAppliedVariant) => {
                    return Err(TableBatchesError::NotApplied(
                        ProbeError::TransientNotApplied,
                    ));
                }
                Some(TableFault::StoreVariantWithNotAppliedProvenance) => {
                    return Err(TableBatchesError::Store(ProbeError::TransientNotApplied));
                }
                Some(TableFault::CommitUnknownLostAnswer) => {
                    let _committed = self
                        .inner
                        .raw()
                        .commit_table_batches(tables)
                        .await
                        .map_err(map_batches_err)?;
                    return Err(TableBatchesError::Store(ProbeError::CommitUnknown));
                }
                Some(TableFault::CommitUnknownLostWrite) => {
                    return Err(TableBatchesError::Store(ProbeError::CommitUnknown));
                }
                Some(TableFault::OutraceSecondaryTables) => {
                    for scoped in tables.iter().skip(1) {
                        self.outrace(scoped.table, scoped.batch).await;
                    }
                }
                None => {}
            }
            self.inner
                .raw()
                .commit_table_batches(tables)
                .await
                .map_err(map_batches_err)
        }

        fn point_lock_keys(&self) -> Option<NonZeroUsize> {
            (*self.probe.inner.point_lock_keys_override.lock())
                .or_else(|| self.inner.raw().point_lock_keys())
        }
    }

    impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
        for InstrumentedStore<Backend>
    {
        type Error = ProbeError<TableCause<Backend>>;

        async fn hydrate_checkpoint(
            &self,
            id: &impl Id,
            schema_version: NonZeroU32,
        ) -> Result<
            CheckpointHydrated<Vec<u8>, Backend::AllPosition>,
            <Self as CheckpointStore<Vec<u8>, Backend::AllPosition>>::Error,
        > {
            self.inner
                .raw()
                .hydrate_checkpoint(id, schema_version)
                .await
                .map_err(ProbeError::Inner)
        }

        async fn commit_checkpoint(
            &self,
            id: &impl Id,
            write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        ) -> Result<
            NonZeroU64,
            CheckpointError<<Self as CheckpointStore<Vec<u8>, Backend::AllPosition>>::Error>,
        > {
            let delay = *self.probe.inner.checkpoint_delay.lock();
            if let Some(wait) = delay {
                sleep(wait).await;
            }
            let revision = self
                .inner
                .raw()
                .commit_checkpoint(id, write)
                .await
                .map_err(map_checkpoint_err)?;
            self.probe
                .inner
                .checkpoint_commits
                .fetch_add(1, Ordering::AcqRel);
            Ok(revision)
        }
    }

    impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
        for InstrumentedStore<Backend>
    {
        async fn commit_checkpoint_with_tables(
            &self,
            checkpoint_id: &impl Id,
            checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
            tables_to_clear: &[&StreamKey],
            tables: &[ScopedTableBatch<'_>],
        ) -> Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>> {
            wait_gate(&self.probe.inner.intake_gate).await;
            let fault = self.probe.inner.checkpoint_table_faults.lock().pop_front();
            match fault {
                Some(TableFault::NotAppliedVariant) => {
                    return Err(
                        TableBatchesError::NotApplied(ProbeError::TransientNotApplied).into(),
                    );
                }
                Some(TableFault::StoreVariantWithNotAppliedProvenance) => {
                    return Err(TableBatchesError::Store(ProbeError::TransientNotApplied).into());
                }
                Some(TableFault::CommitUnknownLostAnswer | TableFault::CommitUnknownLostWrite) => {
                    return Err(TableBatchesError::Store(ProbeError::CommitUnknown).into());
                }
                Some(TableFault::OutraceSecondaryTables) => {
                    for scoped in tables.iter().skip(1) {
                        self.outrace(scoped.table, scoped.batch).await;
                    }
                }
                None => {}
            }
            self.inner
                .raw()
                .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
                .await
                .map_err(|error| match error {
                    AtomicCheckpointError::CheckpointRejected(rejection) => {
                        AtomicCheckpointError::CheckpointRejected(rejection)
                    }
                    AtomicCheckpointError::Tables(table_err) => {
                        AtomicCheckpointError::Tables(map_batches_err(table_err))
                    }
                    other => panic!("unexpected AtomicCheckpointError variant: {other}"),
                })
        }
    }

    impl<Backend: DurableStoreBackend> RawEventStore for InstrumentedStore<Backend> {
        type Error = ProbeError<EventCause<Backend>>;
        type Stream = MapErr<Backend::Stream, MapEventErr<Backend>>;
        type AllPosition = Backend::AllPosition;
        type AllStream = MapErr<Backend::AllStream, MapEventErr<Backend>>;

        async fn append(
            &self,
            id: &StreamKey,
            expected_version: Option<Version>,
            batch: PendingBatch<'_>,
        ) -> Result<Self::AllPosition, AppendError<<Self as RawEventStore>::Error>> {
            self.inner
                .raw()
                .append(id, expected_version, batch)
                .await
                .map_err(map_append_err)
        }

        async fn read_stream(
            &self,
            id: &StreamKey,
            from: Version,
        ) -> Result<Self::Stream, <Self as RawEventStore>::Error> {
            let mapper: MapEventErr<Backend> = ProbeError::Inner;
            self.inner
                .raw()
                .read_stream(id, from)
                .await
                .map(|stream| stream.map_err(mapper))
                .map_err(ProbeError::Inner)
        }

        async fn read_all(
            &self,
            from: Option<Self::AllPosition>,
        ) -> Result<Self::AllStream, <Self as RawEventStore>::Error> {
            let mapper: MapEventErr<Backend> = ProbeError::Inner;
            self.inner
                .raw()
                .read_all(from)
                .await
                .map(|stream| stream.map_err(mapper))
                .map_err(ProbeError::Inner)
        }
    }

    impl<Backend: DurableStoreBackend> CommandInbox for InstrumentedStore<Backend> {
        async fn transfer_authority(
            &self,
            stream: &StreamKey,
            expected: Option<NonZeroU64>,
        ) -> Result<AuthorityChange, InboxError<<Self as RawEventStore>::Error>> {
            self.inner
                .raw()
                .transfer_authority(stream, expected)
                .await
                .map_err(map_inbox_err)
        }

        async fn lookup_command(
            &self,
            stream: &StreamKey,
            key: CommandKey,
        ) -> Result<CommandLookup<Self::AllPosition>, InboxError<<Self as RawEventStore>::Error>>
        {
            self.inner
                .raw()
                .lookup_command(stream, key)
                .await
                .map_err(map_inbox_err)
        }

        async fn commit_command(
            &self,
            stream: &StreamKey,
            write: CommandWrite<'_>,
        ) -> Result<CommandCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>>
        {
            self.inner
                .raw()
                .commit_command(stream, write)
                .await
                .map_err(map_append_err)
        }
    }

    impl<Backend: DurableStoreBackend> PolicyInbox for InstrumentedStore<Backend> {
        async fn read_policy(
            &self,
            stream: &StreamKey,
            key: Option<CommandKey>,
        ) -> Result<PolicyRead<Self::AllPosition>, InboxError<<Self as RawEventStore>::Error>>
        {
            self.inner
                .raw()
                .read_policy(stream, key)
                .await
                .map_err(map_inbox_err)
        }

        async fn compare_policy(
            &self,
            stream: &StreamKey,
            expected: Option<PolicyRevision>,
            value: PolicyValue,
        ) -> Result<PolicyChange, InboxError<<Self as RawEventStore>::Error>> {
            self.inner
                .raw()
                .compare_policy(stream, expected, value)
                .await
                .map_err(map_inbox_err)
        }

        async fn commit_guarded(
            &self,
            stream: &StreamKey,
            expected_policy: Option<PolicyRevision>,
            write: GuardedWrite<'_>,
        ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<<Self as RawEventStore>::Error>>
        {
            self.inner
                .raw()
                .commit_guarded(stream, expected_policy, write)
                .await
                .map_err(map_append_err)
        }
    }

    impl<Backend: DurableStoreBackend> AllWatermarkStore for InstrumentedStore<Backend> {
        async fn await_readable_head(
            &self,
        ) -> Result<Option<Self::AllPosition>, <Self as RawEventStore>::Error> {
            let delay = self.probe.inner.head_delays.lock().pop_front();
            if let Some(wait) = delay {
                sleep(wait).await;
            }
            self.inner
                .raw()
                .await_readable_head()
                .await
                .map_err(ProbeError::Inner)
        }
    }

    impl<Backend: DurableStoreBackend> WakeSource for InstrumentedStore<Backend> {
        type Registration = <Backend as WakeSource>::Registration;
        type Error = <Backend as WakeSource>::Error;

        fn register(
            &self,
            stream: Option<&[u8]>,
        ) -> Result<Self::Registration, <Self as WakeSource>::Error> {
            self.inner.raw().register(stream)
        }

        fn wake(&self, stream: &[u8]) {
            self.inner.raw().wake(stream);
        }
    }

    impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for InstrumentedStore<Backend> {
        type Error = <Backend as SnapshotStore<Vec<u8>, Version>>::Error;

        fn hydrate(
            &self,
            id: &impl Id,
            schema_version: NonZeroU32,
        ) -> impl Future<
            Output = Result<
                Hydrated<Vec<u8>, Version>,
                <Self as SnapshotStore<Vec<u8>, Version>>::Error,
            >,
        > + Send {
            self.inner.raw().hydrate(id, schema_version)
        }

        fn commit(
            &self,
            id: &impl Id,
            schema_version: NonZeroU32,
            position: Version,
            state: &Vec<u8>,
        ) -> impl Future<Output = Result<(), <Self as SnapshotStore<Vec<u8>, Version>>::Error>> + Send
        {
            self.inner.raw().commit(id, schema_version, position, state)
        }
    }
}

// =============================================================================
// Section A: Zero-Shared-Code Reference Models (Proptest 256 / 64 Cases)
// =============================================================================

mod reference_models {
    use core::convert::Infallible;
    use core::future::{Future, ready};
    use core::num::{NonZeroU32, NonZeroUsize};
    use core::time::Duration;
    use std::collections::{BTreeMap, VecDeque};
    use std::sync::{Arc, Weak};

    use bombay::App;
    use bombay::durable::{
        Cancelled, Decision, DurableState, DurableStateHosting, Enqueued, Entities, Handled,
        JobChange, JobDraft, JobQueue, JobQueueHosting, StateCommand, StateEffect, TableKey,
    };
    use bombay::entity::EntityCapacity;
    use bombay::ports::job::{
        DiscardReason, IdempotencyKey, JobAttempt, JobId, JobOutcome, JobPhase, JobQueueSchema,
        JobSchedule, JobTimings, JobWorker, ManualPersistentClock, PersistentTimestamp,
        PriorAttempt, RetryPolicy, UniqueKey,
    };
    use bombay_durable_drivers::fjall::FjallStore;
    use bombay_durable_drivers::memory::InMemoryStore;
    use bombay_durable_drivers::tempdir;
    use mnesis::{AggregateState, DomainEvent, Events, Handle};
    use mnesis_store::Store;
    use parking_lot::Mutex;
    use proptest::prelude::*;
    use proptest::test_runner::{Config as ProptestConfig, TestRunner};
    use serde::{Deserialize, Serialize};
    use tokio::time::{Instant, sleep};

    use crate::fault_store::InstrumentedStore;

    const BASE_MILLIS: u64 = 2_000_000;
    const WAIT_BOUND: Duration = Duration::from_secs(10);

    const fn ts(millis: u64) -> PersistentTimestamp {
        PersistentTimestamp::from_unix_millis(millis)
    }

    fn nz32(val: u32) -> NonZeroU32 {
        NonZeroU32::new(val).expect("nonzero u32")
    }

    fn nz_usize(val: usize) -> NonZeroUsize {
        NonZeroUsize::new(val).expect("nonzero usize")
    }

    // -------------------------------------------------------------------------
    // A1: JobQueue Zero-Shared-Code Reference Model (256 cases)
    // -------------------------------------------------------------------------

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum VaultEvent {
        Posted { amount: u64 },
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct VaultState {
        total: u64,
        posts: u64,
    }

    impl AggregateState for VaultState {
        type Event = VaultEvent;

        fn initial() -> Self {
            Self::default()
        }

        fn apply(self, VaultEvent::Posted { amount }: &VaultEvent) -> Self {
            Self {
                total: self.total.saturating_add(*amount),
                posts: self.posts.saturating_add(1),
            }
        }
    }

    #[mnesis::aggregate(state = VaultState, error = Infallible, id = String)]
    struct VaultAccount;

    struct PostAmount(u64);

    impl Handle<PostAmount> for VaultAccount {
        fn handle(
            _state: &VaultState,
            PostAmount(amount): PostAmount,
        ) -> Result<Option<Events<VaultEvent>>, Infallible> {
            Ok(Some(Events::new(VaultEvent::Posted { amount })))
        }
    }

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    enum StepScript {
        SnoozeThenDone { snoozes: u8, amount: u64 },
        RetryOnceThenDone { amount: u64 },
        FailOnceThenDone { amount: u64 },
        DiscardImmediately,
        ApplyThenFailOnce { amount: u64 },
    }

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct ModelTask {
        seq: u32,
        script: StepScript,
    }

    struct ModelQueue;

    impl JobQueueSchema for ModelQueue {
        const NAME: &'static str = "model_jobs";
        type Payload = ModelTask;
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct ObservedRun {
        seq: u32,
        attempt: u32,
        prior: PriorAttempt,
    }

    #[derive(Debug, thiserror::Error)]
    #[error("synthetic worker failure")]
    struct WorkerBoom;

    struct ModelWorker {
        vaults: Entities<VaultAccount>,
        runs: Arc<Mutex<Vec<ObservedRun>>>,
        snooze_counts: Arc<Mutex<BTreeMap<u32, u8>>>,
        fail_counts: Arc<Mutex<BTreeMap<u32, u8>>>,
    }

    impl ModelWorker {
        fn bump_counter(counters: &Mutex<BTreeMap<u32, u8>>, seq: u32) -> u8 {
            let mut map = counters.lock();
            let slot = map.entry(seq).or_insert(0);
            let prev = *slot;
            *slot = prev.saturating_add(1);
            prev
        }

        async fn post_to_vault(
            &self,
            delivery: &bombay::ports::job::JobDelivery,
            amount: u64,
        ) -> Handled<VaultState, Infallible> {
            self.vaults
                .get("target")
                .handle_job(delivery, PostAmount(amount))
                .await
                .expect("vault handle_job commits")
        }
        async fn post_changed(
            &self,
            delivery: &bombay::ports::job::JobDelivery,
            amount: u64,
        ) -> JobOutcome {
            let handled = self.post_to_vault(delivery, amount).await;
            assert!(matches!(handled, Handled::Decided(Decision::Changed(_))));
            JobOutcome::Done
        }
    }

    impl JobWorker<ModelQueue> for ModelWorker {
        type Error = WorkerBoom;

        async fn run(&self, attempt: JobAttempt<ModelTask>) -> Result<JobOutcome, Self::Error> {
            let task = *attempt.payload();
            self.runs.lock().push(ObservedRun {
                seq: task.seq,
                attempt: attempt.attempt().get(),
                prior: attempt.prior(),
            });
            match task.script {
                StepScript::SnoozeThenDone { snoozes, amount } => {
                    if Self::bump_counter(&self.snooze_counts, task.seq) < snoozes {
                        Ok(JobOutcome::Later(Duration::from_millis(1)))
                    } else {
                        Ok(self.post_changed(attempt.delivery(), amount).await)
                    }
                }
                StepScript::RetryOnceThenDone { amount } => {
                    if attempt.attempt().get() == 1 {
                        Ok(JobOutcome::Retry)
                    } else {
                        Ok(self.post_changed(attempt.delivery(), amount).await)
                    }
                }
                StepScript::FailOnceThenDone { amount } => {
                    if attempt.attempt().get() == 1 {
                        Err(WorkerBoom)
                    } else {
                        Ok(self.post_changed(attempt.delivery(), amount).await)
                    }
                }
                StepScript::DiscardImmediately => Ok(JobOutcome::Discard(DiscardReason::Rejected(
                    Box::from("rejected-by-model"),
                ))),
                StepScript::ApplyThenFailOnce { amount } => {
                    let first_fail = Self::bump_counter(&self.fail_counts, task.seq) == 0;
                    let handled = self.post_to_vault(attempt.delivery(), amount).await;
                    if first_fail {
                        assert!(matches!(handled, Handled::Decided(Decision::Changed(_))));
                        Err(WorkerBoom)
                    } else {
                        assert!(matches!(handled, Handled::Recorded(_)));
                        Ok(JobOutcome::Done)
                    }
                }
            }
        }
    }

    #[derive(Clone, Debug)]
    enum QueueOp {
        RunImmediate {
            script: StepScript,
            idemp_slot: Option<u8>,
        },
        ScheduleUnique {
            key_slot: u8,
            amount: u64,
        },
        CancelUnique {
            key_slot: u8,
        },
    }

    fn queue_op_strategy() -> impl Strategy<Value = QueueOp> {
        let script = prop_oneof![
            (0_u8..=2_u8, 1_u64..=20_u64)
                .prop_map(|(snoozes, amount)| { StepScript::SnoozeThenDone { snoozes, amount } }),
            (1_u64..=20_u64).prop_map(|amount| StepScript::RetryOnceThenDone { amount }),
            (1_u64..=20_u64).prop_map(|amount| StepScript::FailOnceThenDone { amount }),
            Just(StepScript::DiscardImmediately),
            (1_u64..=20_u64).prop_map(|amount| StepScript::ApplyThenFailOnce { amount }),
        ];
        prop_oneof![
            (script, prop::option::of(0_u8..3_u8))
                .prop_map(|(script, idemp_slot)| { QueueOp::RunImmediate { script, idemp_slot } }),
            (0_u8..3_u8, 1_u64..=20_u64)
                .prop_map(|(key_slot, amount)| QueueOp::ScheduleUnique { key_slot, amount }),
            (0_u8..3_u8).prop_map(|key_slot| QueueOp::CancelUnique { key_slot }),
        ]
    }

    /// Independent reference oracle over `BTreeMap` / `VecDeque` sharing zero code with Bombay.
    #[derive(Default)]
    struct QueueOracle {
        idemp_ids: BTreeMap<u8, JobId>,
        unique_live: BTreeMap<u8, JobId>,
        expected_total: u64,
        expected_posts: u64,
        expected_runs: VecDeque<(u32, Vec<(u32, PriorAttempt)>)>,
    }

    async fn wait_job_settled(queue: &JobQueue<ModelQueue>, id: &JobId) -> JobPhase {
        let deadline = Instant::now() + WAIT_BOUND;
        loop {
            let status = queue
                .status(id)
                .await
                .expect("status read succeeds")
                .expect("job row retained");
            let phase = status.row().fields().phase.clone();
            if matches!(phase, JobPhase::Done | JobPhase::Discarded(_)) {
                return phase;
            }
            assert!(Instant::now() < deadline, "job did not settle: {phase:?}");
            sleep(Duration::from_millis(1)).await;
        }
    }

    async fn close_fjall_after_drop(store: FjallStore, weak_store: Weak<()>) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while weak_store.strong_count() > 0 {
            assert!(
                Instant::now() < deadline,
                "dropped app still retained {} Fjall store handles",
                weak_store.strong_count()
            );
            sleep(Duration::from_millis(2)).await;
        }
        store.close().await.expect("fjall closes cleanly");
    }

    #[bombay::test(worker_threads = 2)]
    async fn ref_model_job_queue_256_cases() {
        let handle = tokio::runtime::Handle::current();
        let mut runner = TestRunner::new(ProptestConfig::with_cases(256));
        let strategy = prop::collection::vec(queue_op_strategy(), 1..=6);
        runner
            .run(&strategy, |ops| {
                tokio::task::block_in_place(|| handle.block_on(run_job_queue_case(&ops)))
            })
            .expect("256-case JobQueue reference model must hold");
    }

    async fn apply_queue_op(
        queue: &JobQueue<ModelQueue>,
        oracle: &mut QueueOracle,
        seq: u32,
        op: QueueOp,
    ) -> Result<(), TestCaseError> {
        let far = JobSchedule::At(ts(4_102_444_800_000));
        match op {
            QueueOp::RunImmediate { script, idemp_slot } => {
                let mut draft = JobDraft::new(ModelTask { seq, script });
                if let Some(slot) = idemp_slot {
                    let key = IdempotencyKey::new([b'i', slot]).expect("valid key");
                    draft = draft.idempotent(key);
                }
                let enqueued = queue.enqueue(draft).await.expect("enqueue succeeds");
                if let Some(slot) = idemp_slot
                    && let Some(prev) = oracle.idemp_ids.get(&slot).copied()
                {
                    prop_assert_eq!(enqueued, Enqueued::AlreadySettled(prev));
                    return Ok(());
                }
                let Enqueued::Created(id) = enqueued else {
                    return Err(TestCaseError::fail(format!(
                        "expected Created, got {enqueued:?}"
                    )));
                };
                if let Some(slot) = idemp_slot {
                    oracle.idemp_ids.insert(slot, id);
                }
                let phase = wait_job_settled(queue, &id).await;
                let expected_seq_runs = expected_runs_for(script, &phase, oracle)?;
                oracle.expected_runs.push_back((seq, expected_seq_runs));
            }
            QueueOp::ScheduleUnique { key_slot, amount } => {
                let ukey = UniqueKey::new([b'u', key_slot]).expect("valid unique key");
                let draft = JobDraft::new(ModelTask {
                    seq,
                    script: StepScript::SnoozeThenDone { snoozes: 0, amount },
                })
                .scheduled(far)
                .unique(ukey);
                let enqueued = queue.enqueue(draft).await.expect("unique enqueue succeeds");
                match oracle.unique_live.get(&key_slot).copied() {
                    None => {
                        let Enqueued::Created(id) = enqueued else {
                            return Err(TestCaseError::fail(format!(
                                "expected Created for new unique key, got {enqueued:?}"
                            )));
                        };
                        oracle.unique_live.insert(key_slot, id);
                    }
                    Some(old_id) => {
                        let Enqueued::Replaced { created, replaced } = enqueued else {
                            return Err(TestCaseError::fail(format!(
                                "expected Replaced, got {enqueued:?}"
                            )));
                        };
                        prop_assert_eq!(replaced, old_id);
                        oracle.unique_live.insert(key_slot, created);
                    }
                }
            }
            QueueOp::CancelUnique { key_slot } => {
                let ukey = UniqueKey::new([b'u', key_slot]).expect("valid unique key");
                let cancelled = queue.cancel(&ukey).await.expect("cancel succeeds");
                match oracle.unique_live.remove(&key_slot) {
                    None => prop_assert_eq!(cancelled, Cancelled::NotQueued),
                    Some(old_id) => prop_assert_eq!(cancelled, Cancelled::Removed(old_id)),
                }
            }
        }
        Ok(())
    }

    fn expected_runs_for(
        script: StepScript,
        phase: &JobPhase,
        oracle: &mut QueueOracle,
    ) -> Result<Vec<(u32, PriorAttempt)>, TestCaseError> {
        match script {
            StepScript::SnoozeThenDone { snoozes, amount } => {
                prop_assert_eq!(phase, &JobPhase::Done);
                oracle.expected_total += amount;
                oracle.expected_posts += 1;
                Ok(vec![
                    (1_u32, PriorAttempt::Resolved);
                    usize::from(snoozes) + 1
                ])
            }
            StepScript::RetryOnceThenDone { amount } => {
                prop_assert_eq!(phase, &JobPhase::Done);
                oracle.expected_total += amount;
                oracle.expected_posts += 1;
                Ok(vec![
                    (1, PriorAttempt::Resolved),
                    (2, PriorAttempt::Resolved),
                ])
            }
            StepScript::FailOnceThenDone { amount } | StepScript::ApplyThenFailOnce { amount } => {
                prop_assert_eq!(phase, &JobPhase::Done);
                oracle.expected_total += amount;
                oracle.expected_posts += 1;
                Ok(vec![
                    (1, PriorAttempt::Resolved),
                    (2, PriorAttempt::Unresolved),
                ])
            }
            StepScript::DiscardImmediately => {
                prop_assert_eq!(
                    phase,
                    &JobPhase::Discarded(DiscardReason::Rejected(Box::from("rejected-by-model")))
                );
                Ok(vec![(1, PriorAttempt::Resolved)])
            }
        }
    }

    async fn run_job_queue_case(ops: &[QueueOp]) -> Result<(), TestCaseError> {
        let runs = Arc::new(Mutex::new(Vec::<ObservedRun>::new()));
        let snooze_counts = Arc::new(Mutex::new(BTreeMap::new()));
        let fail_counts = Arc::new(Mutex::new(BTreeMap::new()));
        let runs_w = Arc::clone(&runs);
        let snooze_w = Arc::clone(&snooze_counts);
        let fail_w = Arc::clone(&fail_counts);
        let timings = JobTimings::standard(Duration::from_secs(5))
            .expect("valid timings")
            .with_max_deferrals(nz32(4));
        let retry = RetryPolicy::new(
            Duration::from_millis(1),
            Duration::from_millis(2),
            1.0,
            nz32(5),
        )
        .expect("valid fast retry");
        let mut app = App::begin()
            .store(InMemoryStore::new())
            .open()
            .await
            .expect("model app starts");
        let vault_accounts = app.entity(VaultAccount).await.expect("model app starts");
        let queue = app
            .job_queue({
                let worker = ModelWorker {
                    vaults: vault_accounts.clone(),
                    runs: runs_w,
                    snooze_counts: snooze_w,
                    fail_counts: fail_w,
                };
                JobQueueHosting::<ModelQueue, _>::new(worker, timings).retry(retry)
            })
            .await
            .expect("model app starts");
        let app = app.ready().await.expect("model app starts");
        let vault = vault_accounts.get("target");
        let mut oracle = QueueOracle::default();

        for (idx, op) in ops.iter().enumerate() {
            let seq = u32::try_from(idx + 1).expect("small sequence");
            apply_queue_op(&queue, &mut oracle, seq, op.clone()).await?;
        }

        let observed = runs.lock().clone();
        while let Some((seq, expected_attempts)) = oracle.expected_runs.pop_front() {
            let actual: Vec<(u32, PriorAttempt)> = observed
                .iter()
                .filter(|item| item.seq == seq)
                .map(|item| (item.attempt, item.prior))
                .collect();
            prop_assert_eq!(actual, expected_attempts);
        }

        let final_state = vault.state().await.expect("vault state readable");
        prop_assert_eq!(
            final_state,
            VaultState {
                total: oracle.expected_total,
                posts: oracle.expected_posts,
            }
        );
        app.shutdown().await.expect("model app shuts down cleanly");
        Ok(())
    }

    struct CrashAfterApply {
        vaults: Entities<VaultAccount>,
        notified: Arc<tokio::sync::Notify>,
    }

    impl JobWorker<ModelQueue> for CrashAfterApply {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<ModelTask>) -> Result<JobOutcome, Infallible> {
            let handled = self
                .vaults
                .get("lifeline")
                .handle_job(attempt.delivery(), PostAmount(42))
                .await
                .expect("handle_job commits");
            assert!(matches!(handled, Handled::Decided(Decision::Changed(_))));
            self.notified.notify_one();
            core::future::pending().await
        }
    }

    struct RescueWorker {
        vaults: Entities<VaultAccount>,
        recorded: Arc<Mutex<Vec<(u32, PriorAttempt, bool)>>>,
    }

    impl JobWorker<ModelQueue> for RescueWorker {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<ModelTask>) -> Result<JobOutcome, Infallible> {
            let handled = self
                .vaults
                .get("lifeline")
                .handle_job(attempt.delivery(), PostAmount(42))
                .await
                .expect("dedup handle_job succeeds");
            let was_recorded = matches!(handled, Handled::Recorded(_));
            self.recorded
                .lock()
                .push((attempt.attempt().get(), attempt.prior(), was_recorded));
            Ok(JobOutcome::Done)
        }
    }

    #[bombay::test]
    async fn ref_model_job_queue_lifeline_rescue_on_crash_and_reopen() {
        let dir = tempdir().expect("tempdir created");
        let clock = ManualPersistentClock::starting_at(ts(BASE_MILLIS));
        let applied_tx = Arc::new(tokio::sync::Notify::new());
        let applied_notify = Arc::clone(&applied_tx);

        let store = FjallStore::builder(dir.path()).open().expect("fjall opens");
        let (wrapped1, _probe1, weak1) = InstrumentedStore::wrap_tracked(Store::new(store.clone()));
        let timings = JobTimings::standard(Duration::from_secs(30)).expect("valid timings");
        let clock_r = clock.clock();
        let mut app1 = App::begin()
            .store(wrapped1)
            .open()
            .await
            .expect("app1 starts");
        let vault_accounts = app1.entity(VaultAccount).await.expect("app1 starts");
        let model_queue = app1
            .job_queue({
                let worker = CrashAfterApply {
                    vaults: vault_accounts.clone(),
                    notified: applied_notify,
                };
                JobQueueHosting::<ModelQueue, _>::new(worker, timings).clock(clock_r)
            })
            .await
            .expect("app1 starts");
        let app1 = app1.ready().await.expect("app1 starts");
        let Enqueued::Created(job_id) = model_queue
            .enqueue(JobDraft::new(ModelTask {
                seq: 1,
                script: StepScript::SnoozeThenDone {
                    snoozes: 0,
                    amount: 42,
                },
            }))
            .await
            .expect("enqueue succeeds")
        else {
            panic!("job should be created");
        };
        applied_tx.notified().await;
        // Ungraceful drop simulates node crash mid-lease after entity commit.
        drop((app1, model_queue, vault_accounts));
        close_fjall_after_drop(store, weak1).await;

        // Advance past 60s lease + 5s skew so the reopened node rescues the lapsed claim.
        clock
            .advance(Duration::from_secs(70))
            .expect("clock advances");
        let rescued_runs = Arc::new(Mutex::new(Vec::<(u32, PriorAttempt, bool)>::new()));
        let rescued_w = Arc::clone(&rescued_runs);

        let reopened = FjallStore::builder(dir.path())
            .open()
            .expect("fjall reopens");
        let clock_r2 = clock.clock();
        let mut app2 = App::begin()
            .store(Store::new(reopened.clone()))
            .open()
            .await
            .expect("app2 starts");
        let vault_accounts = app2.entity(VaultAccount).await.expect("app2 starts");
        let model_queue = app2
            .job_queue({
                let worker = RescueWorker {
                    vaults: vault_accounts.clone(),
                    recorded: rescued_w,
                };
                JobQueueHosting::<ModelQueue, _>::new(worker, timings).clock(clock_r2)
            })
            .await
            .expect("app2 starts");
        let app2 = app2.ready().await.expect("app2 starts");
        let phase = wait_job_settled(&model_queue.clone(), &job_id).await;
        assert_eq!(phase, JobPhase::Done);
        assert_eq!(
            rescued_runs.lock().clone(),
            vec![(2, PriorAttempt::Unresolved, true)]
        );
        let final_vault = vault_accounts
            .get("lifeline")
            .state()
            .await
            .expect("vault state readable");
        assert_eq!(
            final_vault,
            VaultState {
                total: 42,
                posts: 1,
            }
        );
        app2.shutdown().await.expect("app2 shuts down cleanly");
        // A kept handle keeps the store open.
        drop((model_queue, vault_accounts));
        reopened.close().await.expect("fjall closes");
    }

    // -------------------------------------------------------------------------
    // A2: DurableState + StateSweeper + Fjall Crash-Reopen Reference Models
    // -------------------------------------------------------------------------

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct CounterDoc {
        value: u64,
    }

    impl DurableState for CounterDoc {
        const NAME: &'static str = "counter_docs";
        type Id = String;
        type Error = Infallible;

        fn key(id: &String) -> TableKey {
            TableKey::try_from_slice(id.as_bytes()).expect("valid key")
        }
    }

    struct SideJobQueue;

    impl JobQueueSchema for SideJobQueue {
        const NAME: &'static str = "side_jobs";
        type Payload = u64;
    }

    struct SideJobCollector {
        seen: Arc<Mutex<Vec<u64>>>,
    }

    impl JobWorker<SideJobQueue> for SideJobCollector {
        type Error = Infallible;

        fn run(
            &self,
            attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.seen.lock().push(*attempt.payload());
            ready(Ok(JobOutcome::Done))
        }
    }

    struct PutDoc {
        value: u64,
        expires: Option<PersistentTimestamp>,
        emit_job: Option<(JobQueue<SideJobQueue>, u64)>,
    }

    impl StateCommand<CounterDoc> for PutDoc {
        type Reply = Option<CounterDoc>;

        fn decide(
            self,
            state: Option<&CounterDoc>,
        ) -> Result<StateEffect<CounterDoc, Option<CounterDoc>>, Infallible> {
            let mut effect = StateEffect::persist(CounterDoc { value: self.value }, state.copied());
            if let Some(at) = self.expires {
                effect = effect.expiring_at(at);
            }
            if let Some((queue, tag)) = self.emit_job {
                effect = effect.with_job(&queue, JobChange::Enqueue(JobDraft::new(tag)));
            }
            Ok(effect)
        }
    }

    struct KeepDoc {
        emit_job: Option<(JobQueue<SideJobQueue>, u64)>,
    }

    impl StateCommand<CounterDoc> for KeepDoc {
        type Reply = Option<CounterDoc>;

        fn decide(
            self,
            state: Option<&CounterDoc>,
        ) -> Result<StateEffect<CounterDoc, Option<CounterDoc>>, Infallible> {
            let mut effect = StateEffect::keep(state.copied());
            if let Some((queue, tag)) = self.emit_job {
                effect = effect.with_job(&queue, JobChange::Enqueue(JobDraft::new(tag)));
            }
            Ok(effect)
        }
    }

    struct DeleteDoc;

    impl StateCommand<CounterDoc> for DeleteDoc {
        type Reply = Option<CounterDoc>;

        fn decide(
            self,
            state: Option<&CounterDoc>,
        ) -> Result<StateEffect<CounterDoc, Option<CounterDoc>>, Infallible> {
            Ok(StateEffect::delete(state.copied()))
        }
    }

    #[derive(Clone, Debug)]
    enum StateOp {
        Put {
            key_idx: u8,
            value: u64,
            ttl_ms: Option<u64>,
            emit_job: bool,
        },
        Keep {
            key_idx: u8,
            emit_job: bool,
        },
        Delete {
            key_idx: u8,
        },
        Advance {
            ms: u64,
        },
        Read {
            key_idx: u8,
        },
    }

    fn state_op_strategy() -> impl Strategy<Value = StateOp> {
        prop_oneof![
            (
                0_u8..4_u8,
                1_u64..=100_u64,
                prop::option::of(10_u64..=80_u64),
                any::<bool>(),
            )
                .prop_map(|(key_idx, value, ttl_ms, emit_job)| StateOp::Put {
                    key_idx,
                    value,
                    ttl_ms,
                    emit_job,
                }),
            (0_u8..4_u8, any::<bool>())
                .prop_map(|(key_idx, emit_job)| StateOp::Keep { key_idx, emit_job }),
            (0_u8..4_u8).prop_map(|key_idx| StateOp::Delete { key_idx }),
            (10_u64..=60_u64).prop_map(|ms| StateOp::Advance { ms }),
            (0_u8..4_u8).prop_map(|key_idx| StateOp::Read { key_idx }),
        ]
    }

    #[derive(Clone, Copy, Debug)]
    struct ModelEntry {
        value: u64,
        expires_at: Option<u64>,
    }

    struct StateOracle {
        now: u64,
        entries: BTreeMap<String, ModelEntry>,
        jobs: Vec<u64>,
        next_tag: u64,
    }

    impl StateOracle {
        fn new() -> Self {
            Self {
                now: BASE_MILLIS,
                entries: BTreeMap::new(),
                jobs: Vec::new(),
                next_tag: 1,
            }
        }

        fn live(&self, key: &str) -> Option<CounterDoc> {
            self.entries.get(key).and_then(|entry| {
                if entry.expires_at.is_some_and(|exp| exp <= self.now) {
                    None
                } else {
                    Some(CounterDoc { value: entry.value })
                }
            })
        }

        fn next_job_tag(&mut self) -> u64 {
            let tag = self.next_tag;
            self.next_tag += 1;
            self.jobs.push(tag);
            tag
        }
    }

    fn key_for(idx: u8) -> String {
        format!("k{idx}")
    }

    async fn wait_jobs_count(seen: &Arc<Mutex<Vec<u64>>>, expected: usize) {
        let deadline = Instant::now() + WAIT_BOUND;
        loop {
            if seen.lock().len() >= expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} jobs, saw {}",
                seen.lock().len()
            );
            sleep(Duration::from_millis(1)).await;
        }
    }

    async fn run_durable_state_ops<Backend: bombay::durable::DurableStoreBackend>(
        entities: &bombay::durable::StateEntities<CounterDoc>,
        queue: &JobQueue<SideJobQueue>,
        clock: &ManualPersistentClock,
        oracle: &mut StateOracle,
        ops: &[StateOp],
        _marker: core::marker::PhantomData<Backend>,
    ) -> Result<(), TestCaseError> {
        for op in ops {
            match *op {
                StateOp::Put {
                    key_idx,
                    value,
                    ttl_ms,
                    emit_job,
                } => {
                    let key = key_for(key_idx);
                    let expected_prev = oracle.live(&key);
                    let expires = ttl_ms.map(|ttl| ts(oracle.now + ttl));
                    let job = emit_job.then(|| (queue.clone(), oracle.next_job_tag()));
                    let observed_prev = entities
                        .get(key.clone())
                        .ask(PutDoc {
                            value,
                            expires,
                            emit_job: job,
                        })
                        .await
                        .expect("put succeeds");
                    prop_assert_eq!(observed_prev, expected_prev);
                    oracle.entries.insert(
                        key,
                        ModelEntry {
                            value,
                            expires_at: ttl_ms.map(|ttl| oracle.now + ttl),
                        },
                    );
                }
                StateOp::Keep { key_idx, emit_job } => {
                    let key = key_for(key_idx);
                    let expected_seen = oracle.live(&key);
                    let job = emit_job.then(|| (queue.clone(), oracle.next_job_tag()));
                    let observed_seen = entities
                        .get(key)
                        .ask(KeepDoc { emit_job: job })
                        .await
                        .expect("keep succeeds");
                    prop_assert_eq!(observed_seen, expected_seen);
                }
                StateOp::Delete { key_idx } => {
                    let key = key_for(key_idx);
                    let expected_prev = oracle.live(&key);
                    let observed_prev = entities
                        .get(key.clone())
                        .ask(DeleteDoc)
                        .await
                        .expect("delete succeeds");
                    prop_assert_eq!(observed_prev, expected_prev);
                    oracle.entries.remove(&key);
                }
                StateOp::Advance { ms } => {
                    clock
                        .advance(Duration::from_millis(ms))
                        .expect("clock advances");
                    oracle.now += ms;
                }
                StateOp::Read { key_idx } => {
                    let key = key_for(key_idx);
                    let expected = oracle.live(&key);
                    let actual = entities.get(key).read().await.expect("read succeeds");
                    prop_assert_eq!(actual, expected);
                }
            }
        }
        Ok(())
    }

    #[bombay::test(worker_threads = 2)]
    async fn ref_model_durable_state_inmemory_256_cases() {
        let handle = tokio::runtime::Handle::current();
        let mut runner = TestRunner::new(ProptestConfig::with_cases(256));
        let strategy = prop::collection::vec(state_op_strategy(), 1..=10);
        runner
            .run(&strategy, |ops| {
                tokio::task::block_in_place(|| handle.block_on(run_inmemory_state_case(&ops)))
            })
            .expect("256-case InMemory DurableState reference model must hold");
    }

    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn run_inmemory_state_case(ops: &[StateOp]) -> Result<(), TestCaseError> {
        let store = Store::new(InMemoryStore::new());
        let clock = ManualPersistentClock::starting_at(ts(BASE_MILLIS));
        let seen_jobs = Arc::new(Mutex::new(Vec::<u64>::new()));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let cap = EntityCapacity::new(nz_usize(2), nz_usize(2)).expect("valid capacity");
        let mut app = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("inmemory state app starts");
        let queue = app
            .job_queue(
                JobQueueHosting::<SideJobQueue, _>::new(
                    SideJobCollector {
                        seen: Arc::clone(&seen_jobs),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("inmemory state app starts");
        let entities = app
            .durable_state(
                DurableStateHosting::<CounterDoc>::new()
                    .capacity(cap)
                    .idle_passivate_after(Duration::from_millis(20))
                    .clock(clock.clock()),
            )
            .await
            .expect("inmemory state app starts");
        let app = app.ready().await.expect("inmemory state app starts");
        let mut oracle = StateOracle::new();

        let split = ops.len() / 2;
        run_durable_state_ops(
            &entities,
            &queue,
            &clock,
            &mut oracle,
            &ops[..split],
            core::marker::PhantomData::<InMemoryStore>,
        )
        .await?;

        // Run a concurrent sweeper host on the same store mid-sequence.
        let mut sweeper_host = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("sweeper host starts");
        sweeper_host
            .durable_state(DurableStateHosting::<CounterDoc>::new().clock(clock.clock()))
            .await
            .expect("sweeper host starts");
        let sweeper_host = sweeper_host.ready().await.expect("sweeper host starts");
        sleep(Duration::from_millis(5)).await;
        sweeper_host
            .shutdown()
            .await
            .expect("sweeper host shuts down");

        run_durable_state_ops(
            &entities,
            &queue,
            &clock,
            &mut oracle,
            &ops[split..],
            core::marker::PhantomData::<InMemoryStore>,
        )
        .await?;

        for idx in 0_u8..4_u8 {
            let key = key_for(idx);
            let actual = entities.get(key.clone()).read().await.expect("final read");
            prop_assert_eq!(actual, oracle.live(&key));
        }
        wait_jobs_count(&seen_jobs, oracle.jobs.len()).await;
        let mut actual_jobs = seen_jobs.lock().clone();
        actual_jobs.sort_unstable();
        let mut expected_jobs = oracle.jobs.clone();
        expected_jobs.sort_unstable();
        prop_assert_eq!(actual_jobs, expected_jobs);

        app.shutdown().await.expect("inmemory state app shuts down");
        Ok(())
    }

    #[bombay::test(worker_threads = 2)]
    async fn ref_model_durable_state_fjall_crash_reopen_64_cases() {
        let handle = tokio::runtime::Handle::current();
        let mut runner = TestRunner::new(ProptestConfig::with_cases(64));
        let strategy = prop::collection::vec(state_op_strategy(), 2..=8);
        runner
            .run(&strategy, |ops| {
                tokio::task::block_in_place(|| handle.block_on(run_fjall_crash_case(&ops)))
            })
            .expect("64-case Fjall crash-reopen DurableState reference model must hold");
    }

    #[allow(
        clippy::cognitive_complexity,
        clippy::too_many_lines,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn run_fjall_crash_case(ops: &[StateOp]) -> Result<(), TestCaseError> {
        let dir = tempdir().expect("tempdir created");
        let clock = ManualPersistentClock::starting_at(ts(BASE_MILLIS));
        let seen_jobs = Arc::new(Mutex::new(Vec::<u64>::new()));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let cap = EntityCapacity::new(nz_usize(2), nz_usize(2)).expect("valid capacity");
        let mut oracle = StateOracle::new();
        let split = ops.len() / 2;

        // Phase 1: run first half on Fjall, then ungracefully drop App (crash).
        let store1 = FjallStore::builder(dir.path()).open().expect("fjall opens");
        let (wrapped1, _probe1, weak1) =
            InstrumentedStore::wrap_tracked(Store::new(store1.clone()));
        let mut app1 = App::begin()
            .store(wrapped1)
            .open()
            .await
            .expect("fjall app1 starts");
        let side_job_queue = app1
            .job_queue(
                JobQueueHosting::<SideJobQueue, _>::new(
                    SideJobCollector {
                        seen: Arc::clone(&seen_jobs),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("fjall app1 starts");
        let counter_doc = app1
            .durable_state(
                DurableStateHosting::<CounterDoc>::new()
                    .capacity(cap)
                    .clock(clock.clock()),
            )
            .await
            .expect("fjall app1 starts");
        let app1 = app1.ready().await.expect("fjall app1 starts");
        run_durable_state_ops(
            &counter_doc.clone(),
            &side_job_queue.clone(),
            &clock,
            &mut oracle,
            &ops[..split],
            core::marker::PhantomData::<FjallStore>,
        )
        .await?;
        wait_jobs_count(&seen_jobs, oracle.jobs.len()).await;
        // Ungraceful drop simulates abrupt crash; close Fjall lock cleanly for reopen.
        drop(app1);
        close_fjall_after_drop(store1, weak1).await;

        // Phase 2: reopen Fjall, run remaining ops (startup also sweeps expired rows).
        let store2 = FjallStore::builder(dir.path())
            .open()
            .expect("fjall reopens");
        let mut app2 = App::begin()
            .store(Store::new(store2.clone()))
            .open()
            .await
            .expect("fjall app2 starts");
        let queue2 = app2
            .job_queue(
                JobQueueHosting::<SideJobQueue, _>::new(
                    SideJobCollector {
                        seen: Arc::clone(&seen_jobs),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("fjall app2 starts");
        let entities2 = app2
            .durable_state(
                DurableStateHosting::<CounterDoc>::new()
                    .capacity(cap)
                    .clock(clock.clock()),
            )
            .await
            .expect("fjall app2 starts");
        let app2 = app2.ready().await.expect("fjall app2 starts");
        run_durable_state_ops(
            &entities2,
            &queue2,
            &clock,
            &mut oracle,
            &ops[split..],
            core::marker::PhantomData::<FjallStore>,
        )
        .await?;

        for idx in 0_u8..4_u8 {
            let key = key_for(idx);
            let actual = entities2
                .get(key.clone())
                .read()
                .await
                .expect("reopened read");
            prop_assert_eq!(actual, oracle.live(&key));
        }
        wait_jobs_count(&seen_jobs, oracle.jobs.len()).await;
        let mut actual_jobs = seen_jobs.lock().clone();
        actual_jobs.sort_unstable();
        actual_jobs.dedup();
        let mut expected_jobs = oracle.jobs.clone();
        expected_jobs.sort_unstable();
        prop_assert_eq!(actual_jobs, expected_jobs);

        app2.shutdown().await.expect("fjall app2 shuts down");
        store2.close().await.expect("fjall2 closes");
        Ok(())
    }
}

// =============================================================================
// Section B: Poll-by-Poll Drop Cancellation Torture (`assert_cancellation_safe`)
// =============================================================================

mod cancellation_torture {
    use core::convert::Infallible;
    use core::future::{Future, ready};
    use core::num::NonZeroU64;
    use core::sync::atomic::{AtomicU64, Ordering};
    use core::time::Duration;
    use std::sync::Arc;

    use bombay::durable::{
        DurableState, DurableStateHosting, Enqueued, ExpiryTick, JobDraft, JobQueueHosting,
        ScanLimit, StateCommand, StateEffect, StateTableHosting, StateTableSchema,
        TableBatchBuilder, TableKey,
    };
    use bombay::ports::job::{
        JobAttempt, JobOutcome, JobQueueSchema, JobSchedule, JobTimings, JobWorker,
        PersistentTimestamp,
    };
    use bombay::{App, MailboxCapacity};
    use bombay_durable_drivers::memory::InMemoryStore;
    use bombay_test_support::assert_cancellation_safe;
    use bytes::Bytes;
    use mnesis_store::Store;
    use serde::{Deserialize, Serialize};
    use tokio::time::timeout;

    use crate::fault_store::InstrumentedStore;

    const CLEAN_TIMEOUT: Duration = Duration::from_secs(3);

    struct CancelTable;
    impl StateTableSchema for CancelTable {
        const NAME: &'static str = "cancel_table";
    }

    struct CancelQueue;
    impl JobQueueSchema for CancelQueue {
        const NAME: &'static str = "cancel_queue";
        type Payload = u64;
    }

    struct NoOpWorker;
    impl JobWorker<CancelQueue> for NoOpWorker {
        type Error = Infallible;
        fn run(
            &self,
            _attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            ready(Ok(JobOutcome::Done))
        }
    }

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct CancelDoc {
        count: u64,
    }

    impl DurableState for CancelDoc {
        const NAME: &'static str = "cancel_docs";
        type Id = String;
        type Error = Infallible;

        fn key(id: &String) -> TableKey {
            TableKey::try_from_slice(id.as_bytes()).expect("valid key")
        }
    }

    struct BumpCount;
    impl StateCommand<CancelDoc> for BumpCount {
        type Reply = u64;
        fn decide(
            self,
            state: Option<&CancelDoc>,
        ) -> Result<StateEffect<CancelDoc, u64>, Infallible> {
            let next = state.map_or(0, |doc| doc.count) + 1;
            Ok(StateEffect::persist(CancelDoc { count: next }, next))
        }
    }

    #[bombay::test(worker_threads = 2)]
    async fn cancellation_safe_state_table_commit_and_scan_expired() {
        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        probe.set_step_yield(true);
        let one_slot = MailboxCapacity::new(1).expect("nonzero capacity");
        let mut app = App::begin().store(store).open().await.expect("app starts");
        let table = app
            .state_table(StateTableHosting::<CancelTable>::new().max_in_flight(one_slot))
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");
        let handle = tokio::runtime::Handle::current();

        // 1. Poll-by-poll drop torture on StateTable::commit with max_in_flight = 1.
        let commit_table = table.clone();
        let commit_handle = handle.clone();
        let seq = Arc::new(AtomicU64::new(1));
        let seq_check = Arc::clone(&seq);
        let committed = tokio::task::spawn_blocking(move || {
            let _guard = commit_handle.enter();
            assert_cancellation_safe(
                64,
                || {
                    let t = commit_table.clone();
                    let n = seq.fetch_add(1, Ordering::AcqRel);
                    async move {
                        let key = TableKey::try_from_slice(format!("c-{n}").as_bytes())
                            .expect("valid key");
                        let mut builder = TableBatchBuilder::new();
                        builder.put(
                            key,
                            Bytes::from_static(b"val"),
                            Some(ExpiryTick::from_raw(10)),
                        );
                        let batch = builder.build().expect("valid batch");
                        t.commit(batch).await
                    }
                },
                |_step| std::thread::sleep(Duration::from_millis(1)),
                |_cancelled_at| {
                    let check_n = seq_check.fetch_add(1, Ordering::AcqRel);
                    let key = TableKey::try_from_slice(format!("chk-{check_n}").as_bytes())
                        .expect("valid key");
                    let mut builder = TableBatchBuilder::new();
                    builder.put(key.clone(), Bytes::from_static(b"ok"), None);
                    let batch = builder.build().expect("valid batch");
                    let res =
                        commit_handle.block_on(timeout(CLEAN_TIMEOUT, commit_table.commit(batch)));
                    let committed = res
                        .expect("no permit leaked after commit drop")
                        .expect("clean commit succeeds");
                    assert!(committed.last_revision.is_some());
                    let read = commit_handle
                        .block_on(timeout(CLEAN_TIMEOUT, commit_table.get(&key)))
                        .expect("read completes")
                        .expect("read succeeds")
                        .expect("row stored");
                    assert_eq!(read.value.as_ref(), b"ok");
                },
            )
        })
        .await
        .expect("commit torture task joins")
        .expect("final commit completes");
        assert!(committed.last_revision.is_some());

        // 2. Poll-by-poll drop torture on StateTable::scan_expired with max_in_flight = 1.
        let scan_table = table.clone();
        let scan_handle = handle.clone();
        let scanned = tokio::task::spawn_blocking(move || {
            let _guard = scan_handle.enter();
            assert_cancellation_safe(
                64,
                || {
                    let t = scan_table.clone();
                    async move {
                        t.scan_expired(
                            ExpiryTick::from_raw(100),
                            None,
                            ScanLimit::new(16).expect("valid limit"),
                        )
                        .await
                    }
                },
                |_step| std::thread::sleep(Duration::from_millis(1)),
                |_cancelled_at| {
                    let page = scan_handle
                        .block_on(timeout(
                            CLEAN_TIMEOUT,
                            scan_table.scan_expired(
                                ExpiryTick::from_raw(100),
                                None,
                                ScanLimit::new(16).expect("valid limit"),
                            ),
                        ))
                        .expect("no permit leaked after scan_expired drop")
                        .expect("clean scan_expired succeeds");
                    assert_ne!(page.entries.len(), 0);
                },
            )
        })
        .await
        .expect("scan_expired torture task joins")
        .expect("final scan_expired completes");
        assert_ne!(scanned.entries.len(), 0);

        app.shutdown().await.expect("app shuts down cleanly");
    }

    #[bombay::test(worker_threads = 2)]
    async fn cancellation_safe_job_queue_enqueue() {
        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        probe.set_step_yield(true);
        let one_slot = MailboxCapacity::new(1).expect("nonzero capacity");
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let mut app = App::begin()
            .mailbox_capacity(one_slot)
            .store(store)
            .open()
            .await
            .expect("app starts");
        let queue = app
            .job_queue(JobQueueHosting::<CancelQueue, _>::new(NoOpWorker, timings))
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");
        let handle = tokio::runtime::Handle::current();
        let far = JobSchedule::At(PersistentTimestamp::from_unix_millis(4_102_444_800_000));
        let seq = Arc::new(AtomicU64::new(1));
        let seq_check = Arc::clone(&seq);
        let q_work = queue.clone();

        let enqueued = tokio::task::spawn_blocking(move || {
            let _guard = handle.enter();
            assert_cancellation_safe(
                64,
                || {
                    let q = q_work.clone();
                    let val = seq.fetch_add(1, Ordering::AcqRel);
                    async move { q.enqueue(JobDraft::new(val).scheduled(far)).await }
                },
                |_step| std::thread::sleep(Duration::from_millis(1)),
                |_cancelled_at| {
                    let val = seq_check.fetch_add(1, Ordering::AcqRel);
                    let res = handle
                        .block_on(timeout(
                            CLEAN_TIMEOUT,
                            q_work.enqueue(JobDraft::new(val).scheduled(far)),
                        ))
                        .expect("no permit leaked after enqueue drop")
                        .expect("clean enqueue succeeds");
                    let Enqueued::Created(id) = res else {
                        panic!("expected Created, got {res:?}");
                    };
                    let status = handle
                        .block_on(timeout(CLEAN_TIMEOUT, q_work.status(&id)))
                        .expect("status read completes")
                        .expect("status read succeeds");
                    assert!(status.is_some());
                },
            )
        })
        .await
        .expect("enqueue torture task joins")
        .expect("final enqueue completes");
        assert!(matches!(enqueued, Enqueued::Created(_)));

        app.shutdown().await.expect("app shuts down cleanly");
    }

    #[bombay::test(worker_threads = 2)]
    async fn cancellation_safe_durable_state_ask() {
        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        probe.set_step_yield(true);
        let one_slot = MailboxCapacity::new(1).expect("nonzero capacity");
        let mut app = App::begin().store(store).open().await.expect("app starts");
        let entities = app
            .durable_state(DurableStateHosting::<CancelDoc>::new().max_in_flight(one_slot))
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");
        let handle = tokio::runtime::Handle::current();
        let doc = entities.get("seat-1");
        let probe_doc = entities.get("seat-probe");

        let final_count = tokio::task::spawn_blocking(move || {
            let _guard = handle.enter();
            assert_cancellation_safe(
                64,
                || {
                    let d = doc.clone();
                    async move { d.ask(BumpCount).await }
                },
                |_step| std::thread::sleep(Duration::from_millis(1)),
                |_cancelled_at| {
                    let next = handle
                        .block_on(timeout(CLEAN_TIMEOUT, probe_doc.ask(BumpCount)))
                        .expect("no seat or permit leaked after ask drop")
                        .expect("clean ask succeeds");
                    assert!(NonZeroU64::new(next).is_some());
                    let stored = handle
                        .block_on(timeout(CLEAN_TIMEOUT, probe_doc.read()))
                        .expect("clean read completes")
                        .expect("clean read succeeds")
                        .expect("state persisted");
                    assert_eq!(stored.count, next);
                },
            )
        })
        .await
        .expect("durable state ask torture task joins")
        .expect("final ask completes");
        assert!(final_count >= 1);

        app.shutdown().await.expect("app shuts down cleanly");
    }
}

// =============================================================================
// Section C: Deterministic Failing `red_witness_trap_*` Tests (All 8 Traps)
// =============================================================================

mod traps {
    use core::convert::Infallible;
    use core::future::{Future, ready};
    use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
    use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use core::time::Duration;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use bombay::durable::{
        Decision, DurableState, DurableStateError, DurableStateHosting, Enqueued, Entities,
        EntityError, ExpectedEntry, Handled, Hosted, IntakeStart, JobChange, JobDraft, JobQueue,
        JobQueueHosting, JobSource, ProjectedEvent, SagaHosting, ScanLimit, StateCallRefusal,
        StateCommand, StateEffect, StoreFaultEscalation, TableKey, TableRange, decode_job_payload,
    };
    use bombay::ports::identity::ProtocolName;
    use bombay::ports::job::{
        DiscardReason, JobAttempt, JobId, JobOutcome, JobPhase, JobQueueSchema, JobSchedule,
        JobTimings, JobWorker, ManualPersistentClock, PersistentTimestamp, PriorAttempt,
        RetryPolicy, UniqueKey,
    };
    use bombay::{App, ShutdownBudget};
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis::{AggregateState, DomainEvent, Events, Handle, Message, React, Saga};
    use mnesis_store::Store;
    use mnesis_store::table::StateTableStore;
    use parking_lot::Mutex;
    use serde::{Deserialize, Serialize};
    use tokio::sync::{Notify, mpsc};
    use tokio::time::{Instant, sleep, timeout};

    use crate::fault_store::{InstrumentedStore, TableFault};

    #[cfg(feature = "remote")]
    use crate::network_support::network::{
        EndpointRole, configuration, reserve_localhost_addresses,
    };
    #[cfg(feature = "remote")]
    use bombay::ports::identity::{DeploymentId, NodeAid};
    #[cfg(feature = "remote")]
    use bombay::remote::{
        InboundJobDelivery, JobDeliveryOutcome, JobPeerResolver, JobResponder, ResolvedJobPeer,
        ZenohJobError, ZenohJobTransport,
    };
    #[cfg(feature = "remote")]
    use bombay::testing::SimulatedMeshIdentity;

    const START_MS: u64 = 5_000_000;
    const BOUND: Duration = Duration::from_secs(10);

    const fn ts(millis: u64) -> PersistentTimestamp {
        PersistentTimestamp::from_unix_millis(millis)
    }

    fn nz32(val: u32) -> NonZeroU32 {
        NonZeroU32::new(val).expect("nonzero u32")
    }

    fn nz64(val: u64) -> NonZeroU64 {
        NonZeroU64::new(val).expect("nonzero u64")
    }

    fn proto(raw: &str) -> ProtocolName {
        ProtocolName::try_from(Box::<str>::from(raw)).expect("valid protocol name")
    }

    // =========================================================================
    // TRAP 1: Two JobQueues fed by the same aggregate collide on JobId/Receipt
    // =========================================================================

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum OrderEvent {
        Placed { order_id: String },
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct OrderState {
        placed: u64,
    }

    impl AggregateState for OrderState {
        type Event = OrderEvent;
        fn initial() -> Self {
            Self::default()
        }
        fn apply(self, OrderEvent::Placed { .. }: &OrderEvent) -> Self {
            Self {
                placed: self.placed + 1,
            }
        }
    }

    #[mnesis::aggregate(state = OrderState, error = Infallible, id = String)]
    struct OrderAggregate;

    struct PlaceOrder(String);

    impl Handle<PlaceOrder> for OrderAggregate {
        fn handle(
            _state: &OrderState,
            PlaceOrder(order_id): PlaceOrder,
        ) -> Result<Option<Events<OrderEvent>>, Infallible> {
            Ok(Some(Events::new(OrderEvent::Placed { order_id })))
        }
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum FulfillmentEvent {
        Audited,
        Notified,
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct FulfillmentState {
        audited: u64,
        notified: u64,
    }

    impl AggregateState for FulfillmentState {
        type Event = FulfillmentEvent;
        fn initial() -> Self {
            Self::default()
        }
        fn apply(self, event: &FulfillmentEvent) -> Self {
            match event {
                FulfillmentEvent::Audited => Self {
                    audited: self.audited + 1,
                    ..self
                },
                FulfillmentEvent::Notified => Self {
                    notified: self.notified + 1,
                    ..self
                },
            }
        }
    }

    #[mnesis::aggregate(state = FulfillmentState, error = Infallible, id = String)]
    struct FulfillmentAggregate;

    struct RecordAudit;
    struct RecordNotice;

    impl Handle<RecordAudit> for FulfillmentAggregate {
        fn handle(
            _state: &FulfillmentState,
            RecordAudit: RecordAudit,
        ) -> Result<Option<Events<FulfillmentEvent>>, Infallible> {
            Ok(Some(Events::new(FulfillmentEvent::Audited)))
        }
    }

    impl Handle<RecordNotice> for FulfillmentAggregate {
        fn handle(
            _state: &FulfillmentState,
            RecordNotice: RecordNotice,
        ) -> Result<Option<Events<FulfillmentEvent>>, Infallible> {
            Ok(Some(Events::new(FulfillmentEvent::Notified)))
        }
    }

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct AuditPayload {
        order_id: String,
        tag: String,
    }

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct NotifyPayload {
        order_id: String,
        channel: String,
    }

    struct AuditJobs;
    impl JobQueueSchema for AuditJobs {
        const NAME: &'static str = "audit_jobs";
        type Payload = AuditPayload;
    }

    struct NotifyJobs;
    impl JobQueueSchema for NotifyJobs {
        const NAME: &'static str = "notify_jobs";
        type Payload = NotifyPayload;
    }

    struct AuditSource;
    impl JobSource<AuditJobs> for AuditSource {
        type Event = OrderEvent;
        fn changes(
            &self,
            event: &ProjectedEvent<OrderEvent>,
        ) -> impl IntoIterator<Item = JobChange<AuditJobs>> {
            let OrderEvent::Placed { order_id } = &event.event;
            Some(JobChange::Enqueue(JobDraft::new(AuditPayload {
                order_id: order_id.clone(),
                tag: String::from("audit-v1"),
            })))
        }
    }

    struct NotifySource;
    impl JobSource<NotifyJobs> for NotifySource {
        type Event = OrderEvent;
        fn changes(
            &self,
            event: &ProjectedEvent<OrderEvent>,
        ) -> impl IntoIterator<Item = JobChange<NotifyJobs>> {
            let OrderEvent::Placed { order_id } = &event.event;
            Some(JobChange::Enqueue(JobDraft::new(NotifyPayload {
                order_id: order_id.clone(),
                channel: String::from("email-v1"),
            })))
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct QueueOutcomeReport {
        job_id: JobId,
        committed_new: bool,
        error_text: Option<String>,
    }

    struct AuditWorker {
        targets: Entities<FulfillmentAggregate>,
        tx: mpsc::Sender<QueueOutcomeReport>,
    }

    impl JobWorker<AuditJobs> for AuditWorker {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<AuditPayload>) -> Result<JobOutcome, Infallible> {
            let job_id = *attempt.delivery().id();
            let res = self
                .targets
                .get(attempt.payload().order_id.clone())
                .handle_job(attempt.delivery(), RecordAudit)
                .await;
            let report = match res {
                Ok(Handled::Decided(Decision::Changed(_))) => QueueOutcomeReport {
                    job_id,
                    committed_new: true,
                    error_text: None,
                },
                Ok(other) => QueueOutcomeReport {
                    job_id,
                    committed_new: false,
                    error_text: Some(format!("non-changed outcome: {other:?}")),
                },
                Err(err) => QueueOutcomeReport {
                    job_id,
                    committed_new: false,
                    error_text: Some(format!("{err:?}")),
                },
            };
            let _sent = self.tx.send(report).await;
            Ok(JobOutcome::Done)
        }
    }

    struct NotifyWorker {
        targets: Entities<FulfillmentAggregate>,
        tx: mpsc::Sender<QueueOutcomeReport>,
    }

    impl JobWorker<NotifyJobs> for NotifyWorker {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<NotifyPayload>) -> Result<JobOutcome, Infallible> {
            let job_id = *attempt.delivery().id();
            let res = self
                .targets
                .get(attempt.payload().order_id.clone())
                .handle_job(attempt.delivery(), RecordNotice)
                .await;
            let report = match res {
                Ok(Handled::Decided(Decision::Changed(_))) => QueueOutcomeReport {
                    job_id,
                    committed_new: true,
                    error_text: None,
                },
                Ok(other) => QueueOutcomeReport {
                    job_id,
                    committed_new: false,
                    error_text: Some(format!("non-changed outcome: {other:?}")),
                },
                Err(err) => QueueOutcomeReport {
                    job_id,
                    committed_new: false,
                    error_text: Some(format!("{err:?}")),
                },
            };
            let _sent = self.tx.send(report).await;
            Ok(JobOutcome::Done)
        }
    }

    #[bombay::test]
    async fn red_witness_trap_01_two_job_queues_same_aggregate_distinct_ids_and_receipts() {
        let (audit_tx, mut audit_rx) = mpsc::channel(4);
        let (notify_tx, mut notify_rx) = mpsc::channel(4);
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");

        let mut app = App::begin()
            .store(InMemoryStore::new())
            .open()
            .await
            .expect("app starts");
        let order_aggregates = app
            .entity(OrderAggregate.family(proto("orders")))
            .await
            .expect("app starts");
        let fulfillment_aggregates = app
            .entity(FulfillmentAggregate.family(proto("fulfillment")))
            .await
            .expect("app starts");
        app.job_queue({
            let worker = AuditWorker {
                targets: fulfillment_aggregates.clone(),
                tx: audit_tx,
            };
            JobQueueHosting::<AuditJobs, _>::new(worker, timings)
                .fed_by(&order_aggregates, AuditSource)
        })
        .await
        .expect("app starts");
        app.job_queue({
            let worker = NotifyWorker {
                targets: fulfillment_aggregates.clone(),
                tx: notify_tx,
            };
            JobQueueHosting::<NotifyJobs, _>::new(worker, timings)
                .fed_by(&order_aggregates, NotifySource)
        })
        .await
        .expect("app starts");
        let app = app.ready().await.expect("app starts");

        let decided = order_aggregates
            .get("ord-1")
            .handle(PlaceOrder(String::from("ord-1")))
            .await
            .expect("order commits");
        assert!(matches!(decided, Decision::Changed(_)));

        let audit_report = timeout(BOUND, audit_rx.recv())
            .await
            .expect("audit job runs")
            .expect("audit report present");
        let notify_report = timeout(BOUND, notify_rx.recv())
            .await
            .expect("notify job runs")
            .expect("notify report present");

        let final_target = fulfillment_aggregates
            .get("ord-1")
            .state()
            .await
            .expect("target state readable");
        app.shutdown().await.expect("app shuts down cleanly");

        // Both queues derived from the same event MUST have distinct JobIds,
        // MUST both commit without PolicyInbox receipt collision, and target MUST have both effects.
        let distinct_job_ids = audit_report.job_id != notify_report.job_id;
        assert_eq!(
            (
                distinct_job_ids,
                audit_report.committed_new,
                audit_report.error_text.as_deref(),
                notify_report.committed_new,
                notify_report.error_text.as_deref(),
                final_target,
            ),
            (
                true,
                true,
                None,
                true,
                None,
                FulfillmentState {
                    audited: 1,
                    notified: 1,
                },
            ),
            "AuditJobs ({:?}) and NotifyJobs ({:?}) collided on JobId / PolicyInbox CommandKey.id",
            audit_report.job_id,
            notify_report.job_id,
        );
    }

    // =========================================================================
    // TRAP 2: PriorAttempt::Unresolved erased on Discard & Remote Uncertain/TransportAccepted
    // =========================================================================

    struct DiscardQueue;
    impl JobQueueSchema for DiscardQueue {
        const NAME: &'static str = "discard_prior_jobs";
        type Payload = u64;
    }

    #[derive(Debug, thiserror::Error)]
    #[error("first attempt failed ambiguously")]
    struct AmbiguousFail;

    struct FailThenDiscardWorker {
        seen_second: Arc<Mutex<Option<PriorAttempt>>>,
    }

    impl JobWorker<DiscardQueue> for FailThenDiscardWorker {
        type Error = AmbiguousFail;
        fn run(
            &self,
            attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, AmbiguousFail>> + Send {
            if attempt.attempt().get() == 1 {
                return ready(Err(AmbiguousFail));
            }
            *self.seen_second.lock() = Some(attempt.prior());
            ready(Ok(JobOutcome::Discard(DiscardReason::Rejected(Box::from(
                "poison-after-fail",
            )))))
        }
    }

    #[cfg(feature = "remote")]
    struct RemotePriorQueue;
    #[cfg(feature = "remote")]
    impl JobQueueSchema for RemotePriorQueue {
        const NAME: &'static str = "remote_prior_jobs";
        type Payload = u64;
    }

    #[cfg(feature = "remote")]
    #[derive(Clone)]
    struct FixedPeerResolver(NodeAid);

    #[cfg(feature = "remote")]
    impl JobPeerResolver<RemotePriorQueue> for FixedPeerResolver {
        type Error = Infallible;
        fn resolve(
            &self,
            _attempt: &JobAttempt<u64>,
        ) -> impl Future<Output = Result<ResolvedJobPeer, Infallible>> + Send {
            ready(Ok(ResolvedJobPeer::new(self.0.clone())))
        }
    }

    #[cfg(feature = "remote")]
    struct ScriptedRemoteResponder {
        first_outcome: JobDeliveryOutcome,
        calls: AtomicUsize,
    }

    #[cfg(feature = "remote")]
    impl JobResponder for ScriptedRemoteResponder {
        fn deliver(
            &self,
            _delivery: InboundJobDelivery,
        ) -> impl Future<Output = JobDeliveryOutcome> + Send + '_ {
            let n = self.calls.fetch_add(1, Ordering::AcqRel);
            ready(if n == 0 {
                self.first_outcome
            } else {
                JobDeliveryOutcome::Committed
            })
        }
    }

    #[cfg(feature = "remote")]
    struct ObservingRemoteWorker {
        transport: ZenohJobTransport<SimulatedMeshIdentity, FixedPeerResolver>,
        observed: Arc<Mutex<Vec<(u32, PriorAttempt)>>>,
    }

    #[cfg(feature = "remote")]
    impl JobWorker<RemotePriorQueue> for ObservingRemoteWorker {
        type Error = ZenohJobError<Infallible>;
        async fn run(&self, attempt: JobAttempt<u64>) -> Result<JobOutcome, Self::Error> {
            self.observed
                .lock()
                .push((attempt.attempt().get(), attempt.prior()));
            JobWorker::<RemotePriorQueue>::run(&self.transport, attempt).await
        }
    }

    #[cfg(feature = "remote")]
    #[allow(
        clippy::cognitive_complexity,
        clippy::too_many_lines,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn run_remote_prior_probe(
        first_outcome: JobDeliveryOutcome,
        dep_tag: &str,
    ) -> PriorAttempt {
        let sender_aid: NodeAid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid sender AID");
        let receiver_aid: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid receiver AID");
        let dep = DeploymentId::try_from(Box::<str>::from(dep_tag)).expect("valid deployment");
        let [listen_addr] = reserve_localhost_addresses::<1>();
        let tls_addr = format!("tls/{listen_addr}");

        let receiver_net = configuration(&tls_addr, &EndpointRole::Receiver);
        let sender_net = configuration(&tls_addr, &EndpointRole::Caller);

        let receiver_app = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                receiver_aid.clone(),
                dep.clone(),
                receiver_net,
                0x2802,
            ))
            .open()
            .await
            .expect("receiver starts");
        let receiver_mesh = receiver_app.mesh_control();
        let receiver_app = receiver_app.ready().await.expect("receiver starts");
        let queue_name =
            bombay::ports::job::JobQueueName::new(RemotePriorQueue::NAME).expect("valid queue");
        let exposure = receiver_mesh
            .expose_jobs(
                &queue_name,
                ScriptedRemoteResponder {
                    first_outcome,
                    calls: AtomicUsize::new(0),
                },
            )
            .await
            .expect("job route exposes");

        let observed = Arc::new(Mutex::new(Vec::<(u32, PriorAttempt)>::new()));
        let observed_w = Arc::clone(&observed);
        let timings = JobTimings::standard(Duration::from_secs(10)).expect("valid timings");
        let retry = RetryPolicy::new(
            Duration::from_millis(5),
            Duration::from_millis(10),
            1.0,
            nz32(4),
        )
        .expect("valid retry");
        let target_aid = receiver_aid.clone();

        let mut sender_app = App::begin()
            .store(InMemoryStore::new())
            .test_identity(SimulatedMeshIdentity::new(
                sender_aid, dep, sender_net, 0x2802,
            ))
            .open()
            .await
            .expect("sender starts");
        let queue = sender_app
            .job_queue({
                let transport = sender_app
                    .mesh_control()
                    .job_transport(FixedPeerResolver(target_aid))
                    .with_timeout(Duration::from_secs(3))
                    .expect("valid timeout");
                JobQueueHosting::<RemotePriorQueue, _>::new(
                    ObservingRemoteWorker {
                        transport,
                        observed: observed_w,
                    },
                    timings,
                )
                .retry(retry)
            })
            .await
            .expect("sender starts");
        let sender_app = sender_app.ready().await.expect("sender starts");

        // Give discovery advertisement a brief moment to settle, then enqueue job.
        sleep(Duration::from_millis(200)).await;
        let Enqueued::Created(job_id) = queue
            .enqueue(JobDraft::new(77))
            .await
            .expect("remote job enqueues")
        else {
            panic!("job should be created");
        };

        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let status = queue
                .status(&job_id)
                .await
                .expect("status reads")
                .expect("row present");
            if status.row().fields().phase == JobPhase::Done {
                break;
            }
            assert!(Instant::now() < deadline, "remote job did not settle");
            sleep(Duration::from_millis(10)).await;
        }

        sender_app.shutdown().await.expect("sender shuts down");
        exposure.withdraw().await.expect("exposure withdraws");
        receiver_app.shutdown().await.expect("receiver shuts down");

        let runs = observed.lock().clone();
        assert!(
            runs.len() >= 2,
            "expected at least 2 attempts for {first_outcome:?}, observed {runs:?}"
        );
        runs[1].1
    }

    #[bombay::test(worker_threads = 2)]
    async fn red_witness_trap_02_prior_attempt_uncertainty_preserved_across_remote_and_discard() {
        // Sub-part 2a: Local JobOutcome::Discard after PriorAttempt::Unresolved MUST retain Unresolved.
        let seen_second = Arc::new(Mutex::new(None));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let retry = RetryPolicy::new(
            Duration::from_millis(1),
            Duration::from_millis(2),
            1.0,
            nz32(3),
        )
        .expect("valid retry");
        let mut app = App::begin()
            .store(InMemoryStore::new())
            .open()
            .await
            .expect("app starts");
        let queue = app
            .job_queue(
                JobQueueHosting::<DiscardQueue, _>::new(
                    FailThenDiscardWorker {
                        seen_second: Arc::clone(&seen_second),
                    },
                    timings,
                )
                .retry(retry),
            )
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");
        let Enqueued::Created(job_id) = queue
            .enqueue(JobDraft::new(1))
            .await
            .expect("enqueue succeeds")
        else {
            panic!("job should be created");
        };
        let deadline = Instant::now() + BOUND;
        let discarded_prior = loop {
            let status = queue
                .status(&job_id)
                .await
                .expect("status reads")
                .expect("row present");
            if matches!(status.row().fields().phase, JobPhase::Discarded(_)) {
                break status.row().fields().prior;
            }
            assert!(Instant::now() < deadline, "discard job did not settle");
            sleep(Duration::from_millis(2)).await;
        };
        app.shutdown().await.expect("app shuts down cleanly");
        assert_eq!(*seen_second.lock(), Some(PriorAttempt::Unresolved));

        // Sub-part 2b: Remote ZenohJobTransport receiving Uncertain or TransportAccepted MUST latch Unresolved.
        #[cfg(feature = "remote")]
        let remote_uncertain_prior =
            run_remote_prior_probe(JobDeliveryOutcome::Uncertain, "trap02-uncertain").await;
        #[cfg(feature = "remote")]
        let remote_accepted_prior =
            run_remote_prior_probe(JobDeliveryOutcome::TransportAccepted, "trap02-accepted").await;

        #[cfg(feature = "remote")]
        assert_eq!(
            (
                discarded_prior,
                remote_uncertain_prior,
                remote_accepted_prior
            ),
            (
                PriorAttempt::Unresolved,
                PriorAttempt::Unresolved,
                PriorAttempt::Unresolved,
            ),
            "PriorAttempt::Unresolved was erased on Discard or remote Uncertain/TransportAccepted"
        );
        #[cfg(not(feature = "remote"))]
        assert_eq!(
            discarded_prior,
            PriorAttempt::Unresolved,
            "PriorAttempt::Unresolved was erased on JobOutcome::Discard"
        );
    }

    // =========================================================================
    // TRAP 3: Rolling-deploy replica N must NOT discard schema N+1 jobs
    // =========================================================================

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct DeployV1Payload {
        item: u64,
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct DeployV2Payload {
        item: u64,
        region: String,
    }

    struct DeployJobsV1;
    impl JobQueueSchema for DeployJobsV1 {
        const NAME: &'static str = "deploy_jobs";
        const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;
        type Payload = DeployV1Payload;
    }

    struct DeployJobsV2;
    impl JobQueueSchema for DeployJobsV2 {
        const NAME: &'static str = "deploy_jobs";
        const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN.saturating_add(1);
        type Payload = DeployV2Payload;
    }

    struct V1Worker {
        done: Arc<Mutex<Vec<u64>>>,
    }
    impl JobWorker<DeployJobsV1> for V1Worker {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<DeployV1Payload>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.done.lock().push(attempt.payload().item);
            ready(Ok(JobOutcome::Done))
        }
    }

    struct V2Worker {
        done: Arc<Mutex<Vec<DeployV2Payload>>>,
    }
    impl JobWorker<DeployJobsV2> for V2Worker {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<DeployV2Payload>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.done.lock().push(attempt.payload().clone());
            ready(Ok(JobOutcome::Done))
        }
    }

    #[bombay::test]
    async fn red_witness_trap_03_rolling_deploy_future_schema_job_not_discarded() {
        let store = Store::new(InMemoryStore::new());
        let clock = ManualPersistentClock::starting_at(ts(START_MS));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");

        // Step 1: Replica N+1 enqueues a schema=2 job scheduled 10ms in the future.
        let mut v2_seed = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("v2 seed app starts");
        let deploy_jobs_v2 = v2_seed
            .job_queue(
                JobQueueHosting::<DeployJobsV2, _>::new(
                    V2Worker {
                        done: Arc::new(Mutex::new(Vec::new())),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v2 seed app starts");
        let v2_seed = v2_seed.ready().await.expect("v2 seed app starts");
        let Enqueued::Created(v2_job_id) = deploy_jobs_v2
            .enqueue(
                JobDraft::new(DeployV2Payload {
                    item: 99,
                    region: String::from("eu-west"),
                })
                .scheduled(JobSchedule::At(ts(START_MS + 10))),
            )
            .await
            .expect("v2 enqueue succeeds")
        else {
            panic!("v2 job should be created");
        };
        v2_seed.shutdown().await.expect("v2 seed app shuts down");

        // Step 2: Advance clock so schema=2 job is due; start old Replica N (schema=1).
        clock
            .advance(Duration::from_millis(20))
            .expect("clock advances");
        let v1_done = Arc::new(Mutex::new(Vec::new()));
        let mut v1_app = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("v1 replica starts");
        let v1_queue = v1_app
            .job_queue(
                JobQueueHosting::<DeployJobsV1, _>::new(
                    V1Worker {
                        done: Arc::clone(&v1_done),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v1 replica starts");
        let v1_app = v1_app.ready().await.expect("v1 replica starts");
        // Enqueue a v1 canary so we know v1's JobRunner completed at least one due scan.
        let Enqueued::Created(canary_id) = v1_queue
            .enqueue(JobDraft::new(DeployV1Payload { item: 1 }))
            .await
            .expect("canary enqueue succeeds")
        else {
            panic!("canary should be created");
        };
        let deadline = Instant::now() + BOUND;
        loop {
            if v1_done.lock().as_slice() == [1] {
                break;
            }
            assert!(Instant::now() < deadline, "v1 canary did not run");
            sleep(Duration::from_millis(2)).await;
        }
        // Let any concurrent in-flight v1 settlement finish.
        sleep(Duration::from_millis(30)).await;
        let v2_status_after_v1 = v1_queue
            .status(&v2_job_id)
            .await
            .expect("v2 row readable")
            .expect("v2 row still present");
        let phase_after_v1 = v2_status_after_v1.row().fields().phase.clone();
        assert_eq!(
            v1_queue
                .status(&canary_id)
                .await
                .expect("canary status")
                .expect("canary present")
                .row()
                .fields()
                .phase,
            JobPhase::Done
        );
        v1_app.shutdown().await.expect("v1 replica shuts down");

        // Step 3: Replica N+1 starts and MUST still be able to claim and execute the schema=2 job!
        assert_ne!(
            phase_after_v1,
            JobPhase::Discarded(DiscardReason::Undecodable),
            "old Replica N (schema=1) permanently discarded future schema=2 job as Undecodable!"
        );

        let v2_done = Arc::new(Mutex::new(Vec::new()));
        let mut v2_app = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("v2 replica starts");
        v2_app
            .job_queue(
                JobQueueHosting::<DeployJobsV2, _>::new(
                    V2Worker {
                        done: Arc::clone(&v2_done),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v2 replica starts");
        let v2_app = v2_app.ready().await.expect("v2 replica starts");
        let deadline = Instant::now() + BOUND;
        loop {
            if v2_done.lock().len() == 1 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "v2 replica did not execute v2 job"
            );
            sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            v2_done.lock().as_slice(),
            &[DeployV2Payload {
                item: 99,
                region: String::from("eu-west"),
            }]
        );
        v2_app.shutdown().await.expect("v2 replica shuts down");
    }

    // =========================================================================
    // TRAP 4: Transient StoreError (ErrorProvenance::NotApplied) must not kill followers
    // =========================================================================

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum IntakeEvent {
        Emitted(u64),
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct IntakeState(u64);

    impl AggregateState for IntakeState {
        type Event = IntakeEvent;
        fn initial() -> Self {
            Self::default()
        }
        fn apply(self, IntakeEvent::Emitted(v): &IntakeEvent) -> Self {
            Self(self.0 + v)
        }
    }

    #[mnesis::aggregate(state = IntakeState, error = Infallible, id = String)]
    struct IntakeAggregate;

    struct EmitValue(u64);

    impl Handle<EmitValue> for IntakeAggregate {
        fn handle(
            _state: &IntakeState,
            EmitValue(v): EmitValue,
        ) -> Result<Option<Events<IntakeEvent>>, Infallible> {
            Ok(Some(Events::new(IntakeEvent::Emitted(v))))
        }
    }

    struct FollowerJobs;
    impl JobQueueSchema for FollowerJobs {
        const NAME: &'static str = "follower_jobs";
        type Payload = u64;
    }

    struct FollowerJobSource;
    impl JobSource<FollowerJobs> for FollowerJobSource {
        type Event = IntakeEvent;
        fn changes(
            &self,
            event: &ProjectedEvent<IntakeEvent>,
        ) -> impl IntoIterator<Item = JobChange<FollowerJobs>> {
            let IntakeEvent::Emitted(v) = event.event;
            Some(JobChange::Enqueue(JobDraft::new(v)))
        }
    }

    struct CollectingWorker {
        values: Arc<Mutex<Vec<u64>>>,
    }
    impl JobWorker<FollowerJobs> for CollectingWorker {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.values.lock().push(*attempt.payload());
            ready(Ok(JobOutcome::Done))
        }
    }

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct SweepDoc {
        val: u64,
    }

    impl DurableState for SweepDoc {
        const NAME: &'static str = "sweep_docs";
        type Id = String;
        type Error = Infallible;
        fn key(id: &String) -> TableKey {
            TableKey::try_from_slice(id.as_bytes()).expect("valid key")
        }
    }

    struct WriteExpiring {
        val: u64,
        at: PersistentTimestamp,
    }

    impl StateCommand<SweepDoc> for WriteExpiring {
        type Reply = ();
        fn decide(
            self,
            _state: Option<&SweepDoc>,
        ) -> Result<StateEffect<SweepDoc, ()>, Infallible> {
            Ok(StateEffect::persist(SweepDoc { val: self.val }, ()).expiring_at(self.at))
        }
    }

    async fn probe_sweeper_recovery(fault: TableFault) -> (bool, bool) {
        let base = Store::new(InMemoryStore::new());
        let clock = ManualPersistentClock::starting_at(ts(START_MS));
        let mut seed_app = App::begin()
            .store(base.clone())
            .open()
            .await
            .expect("seed app starts");
        let sweep_doc = seed_app
            .durable_state(DurableStateHosting::<SweepDoc>::new().clock(clock.clock()))
            .await
            .expect("seed app starts");
        let seed_app = seed_app.ready().await.expect("seed app starts");
        sweep_doc
            .get("exp-1")
            .ask(WriteExpiring {
                val: 1,
                at: ts(START_MS + 10),
            })
            .await
            .expect("seed write succeeds");
        seed_app.shutdown().await.expect("seed app shuts down");
        clock
            .advance(Duration::from_millis(20))
            .expect("clock advances");

        let (sweep_store, sweep_probe) = InstrumentedStore::wrap(base.clone());
        sweep_probe.push_scan_expired_fault(fault);
        let mut sweep_app = App::begin()
            .store(sweep_store)
            .open()
            .await
            .expect("sweep app starts");
        sweep_app
            .durable_state(
                DurableStateHosting::<SweepDoc>::new()
                    .clock(clock.clock())
                    .fault_escalation(StoreFaultEscalation::ReturnErrorOnly),
            )
            .await
            .expect("sweep app starts");
        let sweep_app = sweep_app.ready().await.expect("sweep app starts");
        let sweep_deadline = Instant::now() + Duration::from_secs(3);
        let sweeper_recovered = loop {
            if let Some(table_key) = sweep_probe.table_named(SweepDoc::NAME) {
                let page = base
                    .scan_entries(
                        &table_key,
                        &TableRange::all(),
                        ScanLimit::new(8).expect("valid limit"),
                    )
                    .await
                    .expect("inner scan succeeds");
                if page.entries.is_empty() {
                    break true;
                }
            }
            if Instant::now() >= sweep_deadline {
                break false;
            }
            sleep(Duration::from_millis(10)).await;
        };
        let sweep_shutdown_clean = sweep_app.shutdown().await.is_ok();
        (sweeper_recovered, sweep_shutdown_clean)
    }

    async fn probe_job_followers_recovery(fault: TableFault) -> (bool, bool, bool) {
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let base_jq = Store::new(InMemoryStore::new());
        let (jq_store, jq_probe) = InstrumentedStore::wrap(base_jq);
        let executed = Arc::new(Mutex::new(Vec::<u64>::new()));
        let mut jq_app = App::begin()
            .store(jq_store)
            .open()
            .await
            .expect("jq app starts");
        let intake_aggregates = jq_app
            .entity(IntakeAggregate.family(proto("intake_agg")))
            .await
            .expect("jq app starts");
        let follower_jobs = jq_app
            .job_queue(
                JobQueueHosting::<FollowerJobs, _>::new(
                    CollectingWorker {
                        values: Arc::clone(&executed),
                    },
                    timings,
                )
                .fed_by(&intake_aggregates, FollowerJobSource)
                .intake_start(IntakeStart::Beginning)
                .fault_escalation(StoreFaultEscalation::ReturnErrorOnly),
            )
            .await
            .expect("jq app starts");
        let jq_app = jq_app.ready().await.expect("jq app starts");

        sleep(Duration::from_millis(20)).await;
        jq_probe.push_checkpoint_table_fault(fault);
        jq_probe.push_scan_expired_fault(fault);

        intake_aggregates
            .get("agg-1")
            .handle(EmitValue(11))
            .await
            .expect("event 1 commits");
        let _enqueued = follower_jobs
            .enqueue(JobDraft::new(22))
            .await
            .expect("direct enqueue succeeds");

        let jq_deadline = Instant::now() + Duration::from_secs(3);
        let (intake_recovered, runner_recovered) = loop {
            let vals = executed.lock().clone();
            let has_intake = vals.contains(&11);
            let has_direct = vals.contains(&22);
            if has_intake && has_direct {
                break (true, true);
            }
            if Instant::now() >= jq_deadline {
                break (has_intake, has_direct);
            }
            sleep(Duration::from_millis(10)).await;
        };
        let jq_shutdown_clean = jq_app.shutdown().await.is_ok();
        (intake_recovered, runner_recovered, jq_shutdown_clean)
    }

    async fn run_follower_fault_recovery(fault: TableFault) -> (bool, bool, bool, bool) {
        let (sweeper_recovered, sweep_clean) = probe_sweeper_recovery(fault).await;
        let (intake_recovered, runner_recovered, jq_clean) =
            probe_job_followers_recovery(fault).await;
        (
            sweeper_recovered,
            intake_recovered,
            runner_recovered,
            sweep_clean && jq_clean,
        )
    }

    #[bombay::test]
    async fn transient_not_applied_variants_recover_all_followers() {
        let result = run_follower_fault_recovery(TableFault::NotAppliedVariant).await;
        assert_eq!(result, (true, true, true, true));
    }

    #[bombay::test]
    async fn red_witness_trap_04_transient_store_not_applied_does_not_permanently_kill_followers() {
        // Inject a StoreError whose provenance() == ErrorProvenance::NotApplied via ::Store(err).
        // StateTableReadError::from_store, CommitTablesError::from_store, and TableFollower must
        // honor StoreError::provenance() instead of permanently killing JobRunner, JobIntake, and StateSweeper.
        let result =
            run_follower_fault_recovery(TableFault::StoreVariantWithNotAppliedProvenance).await;
        assert_eq!(
            result,
            (true, true, true, true),
            "transient StoreError with ErrorProvenance::NotApplied permanently killed followers (sweeper, intake, runner, clean_shutdown)"
        );
    }

    // =========================================================================
    // TRAP 5: Saturated JobRunner (free_slots == 0) must pause due table scans
    // =========================================================================

    struct SaturatedQueue;
    impl JobQueueSchema for SaturatedQueue {
        const NAME: &'static str = "saturated_jobs";
        type Payload = u64;
    }

    struct BlockingFirstWorker {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        completed: Arc<AtomicUsize>,
    }

    impl JobWorker<SaturatedQueue> for BlockingFirstWorker {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<u64>) -> Result<JobOutcome, Infallible> {
            if *attempt.payload() == 1 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.completed.fetch_add(1, Ordering::AcqRel);
            Ok(JobOutcome::Done)
        }
    }

    #[bombay::test]
    async fn red_witness_trap_05_saturated_job_runner_pauses_due_scans_at_zero_free_slots() {
        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let completed = Arc::new(AtomicUsize::new(0));
        let timings = JobTimings::standard(Duration::from_secs(30)).expect("valid timings");

        let mut app = App::begin().store(store).open().await.expect("app starts");
        let queue = app
            .job_queue(
                JobQueueHosting::<SaturatedQueue, _>::new(
                    BlockingFirstWorker {
                        entered: Arc::clone(&entered),
                        release: Arc::clone(&release),
                        completed: Arc::clone(&completed),
                    },
                    timings,
                )
                .max_running(NonZeroUsize::MIN),
            )
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");

        // Enqueue 1 blocking job and wait until the sole worker slot is occupied.
        let _first = queue
            .enqueue(JobDraft::new(1))
            .await
            .expect("blocking job enqueues");
        timeout(BOUND, entered.notified())
            .await
            .expect("blocking job enters worker");
        // Enqueue 8 more due jobs, then let any in-flight scan settle.
        for n in 2_u64..=9_u64 {
            let _more = queue.enqueue(JobDraft::new(n)).await.expect("enqueue");
        }
        sleep(Duration::from_millis(80)).await;
        let scans_at_saturation = probe.scan_expired_calls();

        // While free_slots == 0, enqueue 5 more due jobs and cross a full POLL_CEILING (1s) tick.
        for n in 10_u64..=14_u64 {
            let _extra = queue.enqueue(JobDraft::new(n)).await.expect("enqueue");
            sleep(Duration::from_millis(20)).await;
        }
        sleep(Duration::from_millis(1_150)).await;
        let scans_while_saturated = probe.scan_expired_calls() - scans_at_saturation;

        // Release the blocked slot and verify all 14 jobs complete without 1s/job POLL_CEILING stalls.
        release.notify_one();
        let drain_deadline = Instant::now() + Duration::from_secs(5);
        while completed.load(Ordering::Acquire) < 14 && Instant::now() < drain_deadline {
            sleep(Duration::from_millis(5)).await;
        }
        let completed_within_budget = completed.load(Ordering::Acquire);
        app.shutdown().await.expect("app shuts down cleanly");

        assert_eq!(
            (scans_while_saturated, completed_within_budget),
            (0, 14),
            "saturated JobRunner performed {scans_while_saturated} due scans while free_slots == 0 \
             (and drained only {completed_within_budget}/14 jobs in 5s after release; scans_at_sat={scans_at_saturation})"
        );
    }

    // =========================================================================
    // TRAP 6: Swept expired DurableState + keep().with_job() ghost cache & TRAP-6b
    // =========================================================================

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct GhostDoc {
        version: u64,
    }

    impl DurableState for GhostDoc {
        const NAME: &'static str = "ghost_docs";
        type Id = String;
        type Error = Infallible;
        fn key(id: &String) -> TableKey {
            TableKey::try_from_slice(id.as_bytes()).expect("valid key")
        }
    }

    struct GhostJobs;
    impl JobQueueSchema for GhostJobs {
        const NAME: &'static str = "ghost_jobs";
        type Payload = u64;
    }

    struct GhostJobWorker {
        ran: Arc<AtomicUsize>,
    }
    impl JobWorker<GhostJobs> for GhostJobWorker {
        type Error = Infallible;
        fn run(
            &self,
            _attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.ran.fetch_add(1, Ordering::AcqRel);
            ready(Ok(JobOutcome::Done))
        }
    }

    struct PersistGhost {
        version: u64,
        expires: Option<PersistentTimestamp>,
    }
    impl StateCommand<GhostDoc> for PersistGhost {
        type Reply = Option<GhostDoc>;
        fn decide(
            self,
            state: Option<&GhostDoc>,
        ) -> Result<StateEffect<GhostDoc, Option<GhostDoc>>, Infallible> {
            let mut effect = StateEffect::persist(
                GhostDoc {
                    version: self.version,
                },
                state.copied(),
            );
            if let Some(at) = self.expires {
                effect = effect.expiring_at(at);
            }
            Ok(effect)
        }
    }

    struct KeepWithJob {
        queue: JobQueue<GhostJobs>,
        unique: Option<UniqueKey>,
        payload: u64,
    }
    impl StateCommand<GhostDoc> for KeepWithJob {
        type Reply = Option<GhostDoc>;
        fn decide(
            self,
            state: Option<&GhostDoc>,
        ) -> Result<StateEffect<GhostDoc, Option<GhostDoc>>, Infallible> {
            let mut draft = JobDraft::new(self.payload);
            if let Some(ukey) = self.unique {
                draft = draft.unique(ukey);
            }
            Ok(StateEffect::keep(state.copied()).with_job(&self.queue, JobChange::Enqueue(draft)))
        }
    }

    #[bombay::test]
    async fn red_witness_trap_06_swept_expired_durable_state_row_with_keep_and_job_evicts_resident_cache()
     {
        // --- TRAP 6a: Swept expired row + StateEffect::keep().with_job(...) retains ghost revision ---
        let base = Store::new(InMemoryStore::new());
        let (store1, probe1) = InstrumentedStore::wrap(base.clone());
        let clock = ManualPersistentClock::starting_at(ts(START_MS));
        let ran = Arc::new(AtomicUsize::new(0));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");

        let mut host1 = App::begin()
            .store(store1)
            .open()
            .await
            .expect("host1 starts");
        let jobs1 = host1
            .job_queue(
                JobQueueHosting::<GhostJobs, _>::new(
                    GhostJobWorker {
                        ran: Arc::clone(&ran),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("host1 starts");
        let ghost_doc = host1
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("host1 starts");
        let host1 = host1.ready().await.expect("host1 starts");
        let doc1 = ghost_doc.get("g1");

        // Activate warm resident with v1 expiring at START_MS + 10.
        let prev = doc1
            .ask(PersistGhost {
                version: 1,
                expires: Some(ts(START_MS + 10)),
            })
            .await
            .expect("v1 persists");
        assert_eq!(prev, None);

        // Advance clock past TTL and let a real StateSweeper on host2 physically delete the row.
        clock
            .advance(Duration::from_millis(20))
            .expect("clock advances");
        let mut host2 = App::begin()
            .store(base.clone())
            .open()
            .await
            .expect("host2 sweeper starts");
        host2
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("host2 sweeper starts");
        let host2 = host2.ready().await.expect("host2 sweeper starts");
        let ghost_table = probe1
            .table_named(GhostDoc::NAME)
            .expect("ghost table tracked");
        let deadline = Instant::now() + BOUND;
        loop {
            let entry = base
                .get_entry(&ghost_table, &GhostDoc::key(&String::from("g1")))
                .await
                .expect("base read");
            if entry.is_none() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "host2 sweeper did not delete row"
            );
            sleep(Duration::from_millis(2)).await;
        }
        host2.shutdown().await.expect("host2 shuts down");

        // Run StateEffect::keep().with_job(...) on still-warm host1 resident (hits swept == true!).
        let seen_during_keep = doc1
            .ask(KeepWithJob {
                queue: jobs1.clone(),
                unique: None,
                payload: 101,
            })
            .await
            .expect("keep().with_job() succeeds after sweep");
        assert_eq!(seen_during_keep, None);

        // Now run persist(v2) on the same warm resident: if resident cache transitioned to Absent
        // (or evicted to reload), persist(v2) MUST expect ExpectedEntry::Absent in 1 write — NOT
        // re-send the swept ghost ExpectedEntry::Revision(r1) and incur a spurious RowConflict!
        let _discard_prior = probe1.take_recorded_batches();
        let writes_before_v2 = probe1.table_write_calls();
        let seen_before_v2 = doc1
            .ask(PersistGhost {
                version: 2,
                expires: None,
            })
            .await
            .expect("v2 persists");
        let writes_for_v2 = probe1.table_write_calls() - writes_before_v2;
        let v2_batches = probe1.take_recorded_batches();
        let first_v2_condition = v2_batches
            .first()
            .and_then(|batch| batch.conditions.first().copied());
        assert_eq!(seen_before_v2, None);
        host1.shutdown().await.expect("host1 shuts down cleanly");

        // --- TRAP 6b: Interrupting during post-Conflict replan/backoff with 0 writes applied ---
        let base_b = Store::new(InMemoryStore::new());
        let (store_b, probe_b) = InstrumentedStore::wrap(base_b);
        let clock_b = ManualPersistentClock::starting_at(ts(START_MS));
        let budget_b = ShutdownBudget::new(Duration::from_millis(250), Duration::from_millis(100))
            .expect("valid short budget");
        let mut app_b = App::begin()
            .shutdown_budget(budget_b)
            .store(store_b)
            .open()
            .await
            .expect("app_b starts");
        let jobs_b = app_b
            .job_queue(
                JobQueueHosting::<GhostJobs, _>::new(
                    GhostJobWorker {
                        ran: Arc::new(AtomicUsize::new(0)),
                    },
                    timings,
                )
                .clock(clock_b.clock()),
            )
            .await
            .expect("app_b starts");
        let ghost_doc = app_b
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock_b.clock()))
            .await
            .expect("app_b starts");
        let app_b = app_b.ready().await.expect("app_b starts");
        let doc_b = ghost_doc.get("gb");

        // Seed a unique job so OutraceRowRevision triggers JobConflict on the job table.
        let ukey = UniqueKey::new(*b"conflict-key").expect("valid key");
        let far = JobSchedule::At(ts(START_MS + 500_000));
        let _seeded = jobs_b
            .enqueue(JobDraft::new(1).scheduled(far).unique(ukey.clone()))
            .await
            .expect("seed unique job");
        // Warm the resident as Absent, then arm OutraceRowRevision + hold get_entry on replan.
        let _warmed = doc_b
            .ask(PersistGhost {
                version: 1,
                expires: None,
            })
            .await
            .expect("warm resident");
        let entered_replan = probe_b.get_entry_entered();
        probe_b.push_commit_table_fault(TableFault::OutraceSecondaryTables);
        let writes_before_conflict = probe_b.table_write_calls();
        // After JobConflict (proven 0 writes!), backoff sleeps then replan reads get_entry.
        let doc_b_task = doc_b.clone();
        let jobs_b_task = jobs_b.clone();
        let probe_b_task = probe_b.clone();
        let ask_handle = tokio::spawn(async move {
            doc_b_task
                .ask(KeepWithJob {
                    queue: jobs_b_task,
                    unique: Some(ukey),
                    payload: 2,
                })
                .await
        });
        // Wait until attempt 1 hits the OutraceSecondaryTables conflict, then arm the replan gate.
        let conflict_deadline = Instant::now() + BOUND;
        while probe_b_task.table_write_calls() <= writes_before_conflict {
            assert!(Instant::now() < conflict_deadline, "conflict did not fire");
            sleep(Duration::from_millis(1)).await;
        }
        probe_b_task.arm_get_entry_hold_after_conflict();
        timeout(Duration::from_secs(3), entered_replan.notified())
            .await
            .expect("attempt 2 entered replan get_entry after proven-unwritten Conflict");

        // Shut down app_b while attempt 2 is blocked BEFORE submitting any write (0 writes landed!).
        let _shutdown_res = app_b.shutdown().await;
        probe_b.release_get_entry();
        let interrupted_err = ask_handle
            .await
            .expect("ask task joins")
            .expect_err("interrupted command must fail");
        let was_proven_not_run = matches!(
            interrupted_err,
            DurableStateError::NotRun(StateCallRefusal::Interrupted(_))
                | DurableStateError::Stopped
        );

        assert_eq!(
            (writes_for_v2, first_v2_condition, was_proven_not_run),
            (1, Some(ExpectedEntry::Absent), true),
            "TRAP-6 failed: writes_for_v2={writes_for_v2}, first_v2_condition={first_v2_condition:?}, trap6b_err={interrupted_err:?}"
        );
    }

    // =========================================================================
    // TRAP 11: EntityRef::handle_job Superseded & IntakeBehind ergonomics
    // =========================================================================

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum TimerEvent {
        TimerArmed { amount: u64 },
        TimerCancelled,
        TimerFired { amount: u64 },
        Marker,
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct TimerState {
        fired_total: u64,
        fired_count: u64,
    }

    impl AggregateState for TimerState {
        type Event = TimerEvent;
        fn initial() -> Self {
            Self::default()
        }
        fn apply(self, event: &TimerEvent) -> Self {
            match event {
                TimerEvent::TimerFired { amount } => Self {
                    fired_total: self.fired_total + amount,
                    fired_count: self.fired_count + 1,
                },
                TimerEvent::TimerArmed { .. } | TimerEvent::TimerCancelled | TimerEvent::Marker => {
                    self
                }
            }
        }
    }

    #[mnesis::aggregate(state = TimerState, error = Infallible, id = String)]
    struct TimerEntity;

    struct ArmTimer(u64);
    struct CancelTimer;
    struct FireTimer(u64);
    struct AddMarker;

    impl Handle<ArmTimer> for TimerEntity {
        fn handle(
            _state: &TimerState,
            ArmTimer(amount): ArmTimer,
        ) -> Result<Option<Events<TimerEvent>>, Infallible> {
            Ok(Some(Events::new(TimerEvent::TimerArmed { amount })))
        }
    }

    impl Handle<CancelTimer> for TimerEntity {
        fn handle(
            _state: &TimerState,
            CancelTimer: CancelTimer,
        ) -> Result<Option<Events<TimerEvent>>, Infallible> {
            Ok(Some(Events::new(TimerEvent::TimerCancelled)))
        }
    }

    impl Handle<FireTimer> for TimerEntity {
        fn handle(
            _state: &TimerState,
            FireTimer(amount): FireTimer,
        ) -> Result<Option<Events<TimerEvent>>, Infallible> {
            Ok(Some(Events::new(TimerEvent::TimerFired { amount })))
        }
    }

    impl Handle<AddMarker> for TimerEntity {
        fn handle(
            _state: &TimerState,
            AddMarker: AddMarker,
        ) -> Result<Option<Events<TimerEvent>>, Infallible> {
            Ok(Some(Events::new(TimerEvent::Marker)))
        }
    }

    #[derive(Clone, Debug, Deserialize, Serialize)]
    struct TimerPayload {
        entity_id: String,
        amount: u64,
    }

    struct TimerJobs;
    impl JobQueueSchema for TimerJobs {
        const NAME: &'static str = "timer_jobs";
        type Payload = TimerPayload;
    }

    struct TimerJobSource;
    impl JobSource<TimerJobs> for TimerJobSource {
        type Event = TimerEvent;
        fn changes(
            &self,
            event: &ProjectedEvent<TimerEvent>,
        ) -> impl IntoIterator<Item = JobChange<TimerJobs>> {
            let key = UniqueKey::new(event.stream.as_bytes()).expect("valid stream unique key");
            match &event.event {
                TimerEvent::TimerArmed { amount } => Some(JobChange::Enqueue(
                    JobDraft::new(TimerPayload {
                        entity_id: String::from("t1"),
                        amount: *amount,
                    })
                    .unique(key),
                )),
                TimerEvent::TimerCancelled => Some(JobChange::Cancel(key)),
                TimerEvent::TimerFired { .. } | TimerEvent::Marker => None,
            }
        }
    }

    /// Idiomatic doc-pattern worker: `entity.handle_job(attempt.delivery(), cmd).await?; Ok(JobOutcome::Done)`.
    struct IdiomaticTimerWorker {
        entities: Entities<TimerEntity>,
        attempts_log: Arc<Mutex<Vec<(u32, PriorAttempt)>>>,
        pause_before_apply: Option<(Arc<Notify>, Arc<Notify>)>,
    }

    impl JobWorker<TimerJobs> for IdiomaticTimerWorker {
        type Error = EntityError<TimerEntity>;
        async fn run(&self, attempt: JobAttempt<TimerPayload>) -> Result<JobOutcome, Self::Error> {
            self.attempts_log
                .lock()
                .push((attempt.attempt().get(), attempt.prior()));
            if let Some((entered, release)) = &self.pause_before_apply
                && attempt.attempt().get() == 1
            {
                entered.notify_one();
                release.notified().await;
            }
            let payload = attempt.payload();
            let _handled = self
                .entities
                .get(payload.entity_id.clone())
                .handle_job(attempt.delivery(), FireTimer(payload.amount))
                .await?;
            Ok(JobOutcome::Done)
        }
    }

    struct SupersededCheckWorker {
        entities: Entities<TimerEntity>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        attempts: Arc<AtomicUsize>,
        post_handle_ran: Arc<AtomicBool>,
        result: Arc<Mutex<Option<Result<JobOutcome, String>>>>,
    }

    impl JobWorker<TimerJobs> for SupersededCheckWorker {
        type Error = EntityError<TimerEntity>;
        async fn run(&self, attempt: JobAttempt<TimerPayload>) -> Result<JobOutcome, Self::Error> {
            self.attempts.fetch_add(1, Ordering::AcqRel);
            self.entered.notify_one();
            self.release.notified().await;
            let res = self
                .entities
                .get(attempt.payload().entity_id.clone())
                .handle_job(attempt.delivery(), FireTimer(attempt.payload().amount))
                .await;
            let state = match res {
                Ok(state) => state,
                Err(err) => {
                    *self.result.lock() = Some(Err(format!("{err:?}")));
                    return Err(err);
                }
            };
            self.post_handle_ran.store(true, Ordering::Release);
            let _ = state;
            *self.result.lock() = Some(Ok(JobOutcome::Done));
            Ok(JobOutcome::Done)
        }
    }

    #[bombay::test]
    async fn red_witness_trap_11_handle_job_superseded_and_intake_behind_ergonomics() {
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let retry = RetryPolicy::new(
            Duration::from_millis(5),
            Duration::from_millis(10),
            1.0,
            nz32(4),
        )
        .expect("valid retry");

        // Part 11b-1: 250ms store latency on await_readable_head() (> 150ms hardcoded HEAD_PATIENCE)
        // must NOT spuriously fail with IntakeBehind and latch PriorAttempt::Unresolved!
        let base_lat = Store::new(InMemoryStore::new());
        let (store_lat, probe_lat) = InstrumentedStore::wrap(base_lat);
        let lat_log = Arc::new(Mutex::new(Vec::<(u32, PriorAttempt)>::new()));
        let lat_log_w = Arc::clone(&lat_log);
        let mut app_lat = App::begin()
            .store(store_lat)
            .open()
            .await
            .expect("latency app starts");
        let timer_entities = app_lat
            .entity(TimerEntity.family(proto("timers")))
            .await
            .expect("latency app starts");
        app_lat
            .job_queue({
                let worker = IdiomaticTimerWorker {
                    entities: timer_entities.clone(),
                    attempts_log: lat_log_w,
                    pause_before_apply: None,
                };
                JobQueueHosting::<TimerJobs, _>::new(worker, timings)
                    .fed_by(&timer_entities, TimerJobSource)
                    .retry(retry)
            })
            .await
            .expect("latency app starts");
        let app_lat = app_lat.ready().await.expect("latency app starts");

        probe_lat.push_head_delay(Duration::from_millis(250));
        let _armed = timer_entities
            .get("t1")
            .handle(ArmTimer(10))
            .await
            .expect("arm commits");
        let deadline = Instant::now() + BOUND;
        loop {
            let state = timer_entities.get("t1").state().await.expect("state reads");
            if state.fired_count == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "timer did not fire");
            sleep(Duration::from_millis(5)).await;
        }
        let latency_runs = lat_log.lock().clone();
        app_lat.shutdown().await.expect("latency app shuts down");

        // Part 11b-2: Real IntakeBehind (0 writes applied!) must NOT latch PriorAttempt::Unresolved.
        let base_ib = Store::new(InMemoryStore::new());
        let (store_ib, probe_ib) = InstrumentedStore::wrap(base_ib);
        let ib_log = Arc::new(Mutex::new(Vec::<(u32, PriorAttempt)>::new()));
        let ib_log_w = Arc::clone(&ib_log);
        let entered_ib = Arc::new(Notify::new());
        let release_ib = Arc::new(Notify::new());
        let entered_ib_w = Arc::clone(&entered_ib);
        let release_ib_w = Arc::clone(&release_ib);
        let mut app_ib = App::begin()
            .store(store_ib)
            .open()
            .await
            .expect("intake-behind app starts");
        let timer_entities = app_ib
            .entity(TimerEntity.family(proto("timers")))
            .await
            .expect("intake-behind app starts");
        app_ib
            .job_queue({
                let worker = IdiomaticTimerWorker {
                    entities: timer_entities.clone(),
                    attempts_log: ib_log_w,
                    pause_before_apply: Some((entered_ib_w, release_ib_w)),
                };
                JobQueueHosting::<TimerJobs, _>::new(worker, timings)
                    .fed_by(&timer_entities, TimerJobSource)
                    .retry(retry)
            })
            .await
            .expect("intake-behind app starts");
        let app_ib = app_ib.ready().await.expect("intake-behind app starts");
        let _armed = timer_entities
            .get("t1")
            .handle(ArmTimer(20))
            .await
            .expect("arm commits");
        timeout(BOUND, entered_ib.notified())
            .await
            .expect("attempt 1 entered worker");
        // Hold intake and commit a marker event so intake is genuinely behind when attempt 1 calls handle_job.
        probe_ib.hold_intake();
        let _marked = timer_entities
            .get("t1")
            .handle(AddMarker)
            .await
            .expect("marker commits");
        release_ib.notify_one();
        // Wait for attempt 1's IntakeBehind check to fail (> 350ms), then release intake so attempt 2 succeeds.
        sleep(Duration::from_millis(450)).await;
        probe_ib.release_intake();
        let deadline = Instant::now() + BOUND;
        loop {
            let state = timer_entities.get("t1").state().await.expect("state reads");
            if state.fired_count == 1 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timer did not recover after intake caught up"
            );
            sleep(Duration::from_millis(5)).await;
        }
        let intake_behind_runs = ib_log.lock().clone();
        app_ib
            .shutdown()
            .await
            .expect("intake-behind app shuts down");

        // Part 11a: Under conformance law JOB-07, `handle_job` on a superseded own-job
        // returns `Err(JobRefused(Superseded))` (short-circuiting any post-`handle_job`
        // worker side effects via `?`), while `JobRunner::settle` observes `ClaimLost`
        // and drops the stale attempt with ZERO retries!
        let base_sup = Store::new(InMemoryStore::new());
        let entered_sup = Arc::new(Notify::new());
        let release_sup = Arc::new(Notify::new());
        let entered_sup_w = Arc::clone(&entered_sup);
        let release_sup_w = Arc::clone(&release_sup);
        let sup_attempts = Arc::new(AtomicUsize::new(0));
        let sup_attempts_w = Arc::clone(&sup_attempts);
        let sup_post_ran = Arc::new(AtomicBool::new(false));
        let sup_post_ran_w = Arc::clone(&sup_post_ran);
        let sup_worker_result = Arc::new(Mutex::new(None::<Result<JobOutcome, String>>));
        let sup_res_w = Arc::clone(&sup_worker_result);

        let mut app_sup = App::begin()
            .store(base_sup)
            .open()
            .await
            .expect("superseded app starts");
        let timer_entities = app_sup
            .entity(TimerEntity.family(proto("timers")))
            .await
            .expect("superseded app starts");
        app_sup
            .job_queue({
                let worker = SupersededCheckWorker {
                    entities: timer_entities.clone(),
                    entered: entered_sup_w,
                    release: release_sup_w,
                    attempts: sup_attempts_w,
                    post_handle_ran: sup_post_ran_w,
                    result: sup_res_w,
                };
                JobQueueHosting::<TimerJobs, _>::new(worker, timings)
                    .fed_by(&timer_entities, TimerJobSource)
                    .retry(retry)
            })
            .await
            .expect("superseded app starts");
        let app_sup = app_sup.ready().await.expect("superseded app starts");
        let _armed = timer_entities
            .get("t1")
            .handle(ArmTimer(30))
            .await
            .expect("arm commits");
        timeout(BOUND, entered_sup.notified())
            .await
            .expect("worker entered");
        let _cancelled = timer_entities
            .get("t1")
            .handle(CancelTimer)
            .await
            .expect("cancel commits");
        // Let intake absorb cancellation.
        sleep(Duration::from_millis(50)).await;
        release_sup.notify_one();
        let deadline = Instant::now() + BOUND;
        let superseded_outcome = loop {
            let current = sup_worker_result.lock().clone();
            if let Some(res) = current {
                break res;
            }
            assert!(
                Instant::now() < deadline,
                "superseded worker did not finish"
            );
            sleep(Duration::from_millis(2)).await;
        };
        // Wait well past `retry` max backoff (10ms) to prove JobRunner performs 0 retries.
        sleep(Duration::from_millis(60)).await;
        let sup_state = timer_entities.get("t1").state().await.expect("state reads");
        app_sup.shutdown().await.expect("superseded app shuts down");
        assert_eq!(sup_state.fired_count, 0, "cancelled timer must never fire");

        let latency_single_attempt = latency_runs == vec![(1, PriorAttempt::Resolved)];
        let intake_behind_kept_resolved = intake_behind_runs
            .iter()
            .all(|(_, prior)| *prior == PriorAttempt::Resolved);
        let superseded_settled_cleanly = matches!(
            &superseded_outcome,
            Err(msg) if msg.contains("Superseded")
        ) && !sup_post_ran.load(Ordering::Acquire)
            && sup_attempts.load(Ordering::Acquire) == 1;
        assert_eq!(
            (
                latency_single_attempt,
                intake_behind_kept_resolved,
                superseded_settled_cleanly,
            ),
            (true, true, true),
            "TRAP-11 failed: latency_runs={latency_runs:?}, intake_behind_runs={intake_behind_runs:?}, superseded_outcome={superseded_outcome:?}, attempts={}",
            sup_attempts.load(Ordering::Acquire)
        );
    }

    // =========================================================================
    // TRAP 14: ShutdownBudget must govern JobRunner and Saga drain (not hardcoded 1s)
    // =========================================================================

    struct SlowDrainQueue;
    impl JobQueueSchema for SlowDrainQueue {
        const NAME: &'static str = "slow_drain_jobs";
        type Payload = u64;
    }

    struct SlowDrainWorker {
        started: Arc<Notify>,
        completed: Arc<AtomicBool>,
    }

    impl JobWorker<SlowDrainQueue> for SlowDrainWorker {
        type Error = Infallible;
        async fn run(&self, _attempt: JobAttempt<u64>) -> Result<JobOutcome, Infallible> {
            self.started.notify_one();
            // 1,500ms > hardcoded 1s DRAIN, well inside 3s before_reserve of ShutdownBudget(4s, 1s).
            sleep(Duration::from_millis(1_500)).await;
            self.completed.store(true, Ordering::Release);
            Ok(JobOutcome::Done)
        }
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum SagaSourceEvent {
        Triggered { id: String },
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct SagaSourceState;

    impl AggregateState for SagaSourceState {
        type Event = SagaSourceEvent;
        fn initial() -> Self {
            Self
        }
        fn apply(self, _: &SagaSourceEvent) -> Self {
            self
        }
    }

    #[mnesis::aggregate(state = SagaSourceState, error = Infallible, id = String)]
    struct SagaSourceAggregate;

    struct TriggerSaga(String);
    impl Handle<TriggerSaga> for SagaSourceAggregate {
        fn handle(
            _state: &SagaSourceState,
            TriggerSaga(id): TriggerSaga,
        ) -> Result<Option<Events<SagaSourceEvent>>, Infallible> {
            Ok(Some(Events::new(SagaSourceEvent::Triggered { id })))
        }
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
    enum DrainSagaEvent {
        Recorded { id: String },
    }

    #[derive(Clone, Debug, Default, Eq, PartialEq)]
    struct DrainSagaState {
        count: u64,
    }

    impl AggregateState for DrainSagaState {
        type Event = DrainSagaEvent;
        fn initial() -> Self {
            Self::default()
        }
        fn apply(self, _: &DrainSagaEvent) -> Self {
            Self {
                count: self.count + 1,
            }
        }
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct DrainSagaCmd {
        id: String,
    }

    impl Message for DrainSagaCmd {}

    #[mnesis::aggregate(state = DrainSagaState, error = Infallible, id = String)]
    struct DrainSaga;

    impl Saga for DrainSaga {
        type CorrelationKey = String;
        type Command = DrainSagaCmd;

        fn intent_for(DrainSagaEvent::Recorded { id }: &DrainSagaEvent) -> Option<DrainSagaCmd> {
            Some(DrainSagaCmd { id: id.clone() })
        }
    }

    impl React<SagaSourceEvent> for DrainSaga {
        fn correlate(SagaSourceEvent::Triggered { id }: &SagaSourceEvent) -> Option<String> {
            Some(id.clone())
        }
        fn react(
            _state: &DrainSagaState,
            SagaSourceEvent::Triggered { id }: &SagaSourceEvent,
        ) -> Result<Option<Events<DrainSagaEvent>>, Infallible> {
            Ok(Some(Events::new(DrainSagaEvent::Recorded {
                id: id.clone(),
            })))
        }
    }

    struct DrainSagaQueue;
    impl JobQueueSchema for DrainSagaQueue {
        const NAME: &'static str = "drain_saga_jobs";
        type Payload = DrainSagaCmd;
    }

    struct DrainSagaJobWorker;
    impl JobWorker<DrainSagaQueue> for DrainSagaJobWorker {
        type Error = Infallible;
        fn run(
            &self,
            _attempt: JobAttempt<DrainSagaCmd>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            ready(Ok(JobOutcome::Done))
        }
    }

    #[bombay::test]
    async fn red_witness_trap_14_shutdown_budget_governs_job_runner_and_saga_drain() {
        let budget = ShutdownBudget::new(Duration::from_secs(4), Duration::from_secs(1))
            .expect("valid 4s total / 1s reserve budget (3s follower drain)");
        let timings = JobTimings::standard(Duration::from_secs(10)).expect("valid timings");

        // Part 14a: In-flight 1,500ms JobWorker must finish cleanly under 4s ShutdownBudget.
        let job_store = Store::new(InMemoryStore::new());
        let started = Arc::new(Notify::new());
        let completed = Arc::new(AtomicBool::new(false));
        let mut job_app = App::begin()
            .shutdown_budget(budget)
            .store(job_store.clone())
            .open()
            .await
            .expect("job app starts");
        let slow_drain_queue = job_app
            .job_queue(JobQueueHosting::<SlowDrainQueue, _>::new(
                SlowDrainWorker {
                    started: Arc::clone(&started),
                    completed: Arc::clone(&completed),
                },
                timings,
            ))
            .await
            .expect("job app starts");
        let job_app = job_app.ready().await.expect("job app starts");
        let Enqueued::Created(job_id) = slow_drain_queue
            .enqueue(JobDraft::new(1))
            .await
            .expect("enqueue succeeds")
        else {
            panic!("job should be created");
        };
        timeout(BOUND, started.notified())
            .await
            .expect("slow worker started");
        job_app
            .shutdown()
            .await
            .expect("job app shuts down cleanly");
        let job_worker_finished = completed.load(Ordering::Acquire);

        // Verify persisted job row settled to Done (not abandoned Running).
        let mut check_app = App::begin()
            .store(job_store)
            .open()
            .await
            .expect("check app starts");
        let slow_drain_queue = check_app
            .job_queue(JobQueueHosting::<SlowDrainQueue, _>::new(
                SlowDrainWorker {
                    started: Arc::new(Notify::new()),
                    completed: Arc::new(AtomicBool::new(false)),
                },
                timings,
            ))
            .await
            .expect("check app starts");
        let check_app = check_app.ready().await.expect("check app starts");
        let job_phase_after_shutdown = slow_drain_queue
            .status(&job_id)
            .await
            .expect("status reads")
            .expect("row retained")
            .row()
            .fields()
            .phase
            .clone();
        check_app.shutdown().await.expect("check app shuts down");

        // Part 14b: Saga final checkpoint taking 1,500ms must commit cleanly under 4s ShutdownBudget.
        let saga_base = Store::new(InMemoryStore::new());
        let (saga_store, saga_probe) = InstrumentedStore::wrap(saga_base);
        let saga_hosting = SagaHosting::new(DrainSaga, proto("drain_saga"))
            .checkpoint_every(nz64(100))
            .on_queue(JobQueueHosting::<DrainSagaQueue, _>::new(
                DrainSagaJobWorker,
                timings,
            ))
            .react_from_family::<SagaSourceEvent, 0>(proto("saga_src"));
        let mut saga_app = App::begin()
            .shutdown_budget(budget)
            .store(saga_store)
            .open()
            .await
            .expect("saga app starts");
        let saga_source_aggregates = saga_app
            .entity(SagaSourceAggregate.family(proto("saga_src")))
            .await
            .expect("saga app starts");
        let saga_ref = saga_app.saga(saga_hosting).await.expect("saga app starts");
        let saga_app = saga_app.ready().await.expect("saga app starts");
        let _triggered = saga_source_aggregates
            .get("s1")
            .handle(TriggerSaga(String::from("s1")))
            .await
            .expect("saga source event commits");
        let deadline = Instant::now() + BOUND;
        while saga_ref.processed_count() < 1 {
            assert!(Instant::now() < deadline, "saga did not react");
            sleep(Duration::from_millis(5)).await;
        }
        let checkpoints_before_shutdown = saga_probe.checkpoint_commits();
        // Delay final checkpoint write by 1,500ms (> 1s STOP_GRACE, < 3s ShutdownBudget before_reserve).
        saga_probe.set_checkpoint_delay(Some(Duration::from_millis(1_500)));
        saga_app
            .shutdown()
            .await
            .expect("saga app shuts down cleanly");
        let saga_final_checkpoint_committed =
            saga_probe.checkpoint_commits() > checkpoints_before_shutdown;

        assert_eq!(
            (
                job_worker_finished,
                job_phase_after_shutdown,
                saga_final_checkpoint_committed,
            ),
            (true, JobPhase::Done, true),
            "ShutdownBudget(4s, 1s) was ignored by hardcoded 1s JobRunner DRAIN / Saga STOP_GRACE"
        );
    }

    // =========================================================================
    // LOOP 2 RE-ATTACK 1: TRAP-3 Mixed-Page Future-Schema Cursor Pagination
    // =========================================================================

    struct InterleavedDeploySeed {
        future_ids: Vec<JobId>,
        first_valid_id: JobId,
        second_valid_id: JobId,
    }

    async fn seed_interleaved_deploy_jobs(
        base: &Store<InMemoryStore>,
        clock: &ManualPersistentClock,
        timings: JobTimings,
        identical_timestamps: bool,
    ) -> InterleavedDeploySeed {
        let times = if identical_timestamps {
            [ts(START_MS + 10); 5]
        } else {
            [
                ts(START_MS + 10),
                ts(START_MS + 20),
                ts(START_MS + 30),
                ts(START_MS + 40),
                ts(START_MS + 50),
            ]
        };

        let mut v2_seed = App::begin()
            .store(base.clone())
            .open()
            .await
            .expect("v2 seed app starts");
        let v2_queue = v2_seed
            .job_queue(
                JobQueueHosting::<DeployJobsV2, _>::new(
                    V2Worker {
                        done: Arc::new(Mutex::new(Vec::new())),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v2 seed app starts");
        let v2_seed = v2_seed.ready().await.expect("v2 seed app starts");
        let mut future_ids = Vec::new();
        for (item, at, region) in [
            (901_u64, times[0], "eu-west-1"),
            (902_u64, times[2], "us-east-1"),
            (903_u64, times[4], "ap-south-1"),
        ] {
            let Enqueued::Created(job_id) = v2_queue
                .enqueue(
                    JobDraft::new(DeployV2Payload {
                        item,
                        region: String::from(region),
                    })
                    .scheduled(JobSchedule::At(at)),
                )
                .await
                .expect("v2 enqueue succeeds")
            else {
                panic!("v2 future job should be created");
            };
            future_ids.push(job_id);
        }
        v2_seed.shutdown().await.expect("v2 seed shuts down");

        let mut v1_seed = App::begin()
            .store(base.clone())
            .open()
            .await
            .expect("v1 seed app starts");
        let v1_seed_queue = v1_seed
            .job_queue(
                JobQueueHosting::<DeployJobsV1, _>::new(
                    V1Worker {
                        done: Arc::new(Mutex::new(Vec::new())),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v1 seed app starts");
        let v1_seed = v1_seed.ready().await.expect("v1 seed app starts");
        let Enqueued::Created(first_valid_id) = v1_seed_queue
            .enqueue(
                JobDraft::new(DeployV1Payload { item: 101 }).scheduled(JobSchedule::At(times[1])),
            )
            .await
            .expect("first valid job enqueues")
        else {
            panic!("first valid job should be created");
        };
        let Enqueued::Created(second_valid_id) = v1_seed_queue
            .enqueue(
                JobDraft::new(DeployV1Payload { item: 102 }).scheduled(JobSchedule::At(times[3])),
            )
            .await
            .expect("second valid job enqueues")
        else {
            panic!("second valid job should be created");
        };
        v1_seed.shutdown().await.expect("v1 seed shuts down");

        InterleavedDeploySeed {
            future_ids,
            first_valid_id,
            second_valid_id,
        }
    }

    #[allow(
        clippy::cognitive_complexity,
        reason = "keep the complete test scenario and its assertions together"
    )]
    async fn verify_v1_advances_past_future_rows(
        base: &Store<InMemoryStore>,
        clock: &ManualPersistentClock,
        timings: JobTimings,
        seed: &InterleavedDeploySeed,
        identical_timestamps: bool,
        max_running: NonZeroUsize,
    ) {
        let (v1_store, v1_probe) = InstrumentedStore::wrap(base.clone());
        v1_probe.set_point_lock_keys(Some(NonZeroUsize::new(2).expect("nonzero page size")));
        let v1_done = Arc::new(Mutex::new(Vec::new()));
        let mut v1_app = App::begin()
            .store(v1_store)
            .open()
            .await
            .expect("v1 replica starts");
        let v1_queue = v1_app
            .job_queue(
                JobQueueHosting::<DeployJobsV1, _>::new(
                    V1Worker {
                        done: Arc::clone(&v1_done),
                    },
                    timings,
                )
                .max_running(max_running)
                .clock(clock.clock()),
            )
            .await
            .expect("v1 replica starts");
        let v1_app = v1_app.ready().await.expect("v1 replica starts");

        let deadline = Instant::now() + BOUND;
        while !{
            let done_set: BTreeSet<u64> = v1_done.lock().iter().copied().collect();
            done_set.contains(&101) && done_set.contains(&102)
        } {
            assert!(
                Instant::now() < deadline,
                "v1 replica stalled behind schema=2 prefix (identical={identical_timestamps})"
            );
            sleep(Duration::from_millis(5)).await;
        }
        let settle_deadline = Instant::now() + BOUND;
        loop {
            let first_done = v1_queue
                .status(&seed.first_valid_id)
                .await
                .expect("status first")
                .expect("first row present")
                .row()
                .fields()
                .phase
                == JobPhase::Done;
            let second_done = v1_queue
                .status(&seed.second_valid_id)
                .await
                .expect("status second")
                .expect("second row present")
                .row()
                .fields()
                .phase
                == JobPhase::Done;
            if first_done && second_done {
                break;
            }
            assert!(Instant::now() < settle_deadline, "v1 rows did not settle");
            sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            v1_done.lock().iter().copied().collect::<BTreeSet<_>>(),
            BTreeSet::from([101, 102])
        );
        for future_id in &seed.future_ids {
            let phase = v1_queue
                .status(future_id)
                .await
                .expect("future row status")
                .expect("future row still present")
                .row()
                .fields()
                .phase
                .clone();
            assert_eq!(
                phase,
                JobPhase::Scheduled,
                "v1 replica must leave future schema=2 row Scheduled (identical={identical_timestamps})"
            );
        }
        v1_app.shutdown().await.expect("v1 replica shuts down");
    }

    async fn verify_v2_completes_future_rows(
        base: Store<InMemoryStore>,
        clock: &ManualPersistentClock,
        timings: JobTimings,
        identical_timestamps: bool,
    ) {
        let v2_done = Arc::new(Mutex::new(Vec::new()));
        let mut v2_app = App::begin()
            .store(base)
            .open()
            .await
            .expect("v2 replica starts");
        v2_app
            .job_queue(
                JobQueueHosting::<DeployJobsV2, _>::new(
                    V2Worker {
                        done: Arc::clone(&v2_done),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v2 replica starts");
        let v2_app = v2_app.ready().await.expect("v2 replica starts");
        let v2_deadline = Instant::now() + BOUND;
        while v2_done.lock().len() < 3 {
            assert!(
                Instant::now() < v2_deadline,
                "v2 replica did not complete all 3 future rows (identical={identical_timestamps}, done={:?})",
                *v2_done.lock()
            );
            sleep(Duration::from_millis(5)).await;
        }
        let completed_v2: BTreeSet<u64> = v2_done.lock().iter().map(|p| p.item).collect();
        assert_eq!(completed_v2, BTreeSet::from([901, 902, 903]));
        v2_app.shutdown().await.expect("v2 replica shuts down");
    }

    async fn run_mixed_page_cursor_attack(identical_timestamps: bool, max_running: NonZeroUsize) {
        let base = Store::new(InMemoryStore::new());
        let clock = ManualPersistentClock::starting_at(ts(START_MS));
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let seed = seed_interleaved_deploy_jobs(&base, &clock, timings, identical_timestamps).await;
        clock
            .advance(Duration::from_millis(100))
            .expect("clock advances past all 5 due rows");
        verify_v1_advances_past_future_rows(
            &base,
            &clock,
            timings,
            &seed,
            identical_timestamps,
            max_running,
        )
        .await;
        verify_v2_completes_future_rows(base, &clock, timings, identical_timestamps).await;
    }

    #[bombay::test]
    async fn loop2_reattack_trap_03_mixed_page_future_schema_cursor_pagination() {
        let one = NonZeroUsize::MIN;
        let two = NonZeroUsize::new(2).expect("nonzero");
        // Interleaved ascending timestamps across 2-row page boundaries with 1 slot and 2 slots.
        run_mixed_page_cursor_attack(false, one).await;
        run_mixed_page_cursor_attack(false, two).await;
        // Identical attention timestamps across 2-row page boundaries with 2 slots.
        run_mixed_page_cursor_attack(true, two).await;
    }

    // =========================================================================
    // LOOP 2 RE-ATTACK 2: TRAP-5 Multi-Slot Rapid Handoff & TRAP-6 Swept Re-Creation
    // =========================================================================

    struct RapidWaveQueue;
    impl JobQueueSchema for RapidWaveQueue {
        const NAME: &'static str = "rapid_wave_jobs";
        type Payload = u64;
    }

    struct RapidWaveWorker {
        both_entered: Arc<Notify>,
        release_initial: Arc<Notify>,
        initial_entered: Arc<AtomicUsize>,
        active: Arc<AtomicUsize>,
        peak_active: Arc<AtomicUsize>,
        completed: Arc<Mutex<Vec<u64>>>,
    }

    impl JobWorker<RapidWaveQueue> for RapidWaveWorker {
        type Error = Infallible;
        async fn run(&self, attempt: JobAttempt<u64>) -> Result<JobOutcome, Infallible> {
            let now_active = self.active.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak_active.fetch_max(now_active, Ordering::AcqRel);
            let payload = *attempt.payload();
            if payload <= 2 {
                if self.initial_entered.fetch_add(1, Ordering::AcqRel) + 1 == 2 {
                    self.both_entered.notify_one();
                }
                self.release_initial.notified().await;
            } else {
                sleep(Duration::from_millis(5)).await;
            }
            self.active.fetch_sub(1, Ordering::AcqRel);
            self.completed.lock().push(payload);
            Ok(JobOutcome::Done)
        }
    }

    struct CollectingGhostJobWorker {
        ran: Arc<Mutex<Vec<u64>>>,
    }

    impl JobWorker<GhostJobs> for CollectingGhostJobWorker {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.ran.lock().push(*attempt.payload());
            ready(Ok(JobOutcome::Done))
        }
    }

    #[bombay::test]
    async fn loop2_reattack_trap_05_06_multi_slot_rapid_handoff_and_swept_recreation() {
        let timings = JobTimings::standard(Duration::from_secs(30)).expect("valid timings");

        // --- Part A (TRAP-5): Rapid 20-job wave through max_running = 2 ---
        let base_wave = Store::new(InMemoryStore::new());
        let (store_wave, probe_wave) = InstrumentedStore::wrap(base_wave);
        let both_entered = Arc::new(Notify::new());
        let release_initial = Arc::new(Notify::new());
        let initial_entered = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let peak_active = Arc::new(AtomicUsize::new(0));
        let completed_wave = Arc::new(Mutex::new(Vec::<u64>::new()));

        let mut app_wave = App::begin()
            .store(store_wave)
            .open()
            .await
            .expect("rapid wave app starts");
        let wave_queue = app_wave
            .job_queue(
                JobQueueHosting::<RapidWaveQueue, _>::new(
                    RapidWaveWorker {
                        both_entered: Arc::clone(&both_entered),
                        release_initial: Arc::clone(&release_initial),
                        initial_entered: Arc::clone(&initial_entered),
                        active: Arc::clone(&active),
                        peak_active: Arc::clone(&peak_active),
                        completed: Arc::clone(&completed_wave),
                    },
                    timings,
                )
                .max_running(NonZeroUsize::new(2).expect("two slots")),
            )
            .await
            .expect("rapid wave app starts");
        let app_wave = app_wave.ready().await.expect("rapid wave app starts");

        // Saturate both slots with jobs 1 and 2.
        for payload in 1_u64..=2_u64 {
            let _created = wave_queue
                .enqueue(JobDraft::new(payload))
                .await
                .expect("initial job enqueues");
        }
        timeout(BOUND, both_entered.notified())
            .await
            .expect("both slots became occupied");

        // Enqueue 13 more jobs while saturated, let any in-flight scan settle, then record baseline.
        for payload in 3_u64..=15_u64 {
            let _created = wave_queue
                .enqueue(JobDraft::new(payload))
                .await
                .expect("queued wave job enqueues");
        }
        sleep(Duration::from_millis(80)).await;
        let scans_at_saturation = probe_wave.scan_expired_calls();

        // Enqueue final 5 jobs (total = 20) across >1.15s POLL_CEILING while both slots remain full.
        for payload in 16_u64..=20_u64 {
            let _created = wave_queue
                .enqueue(JobDraft::new(payload))
                .await
                .expect("tail wave job enqueues");
            sleep(Duration::from_millis(20)).await;
        }
        sleep(Duration::from_millis(1_150)).await;
        let scans_while_saturated = probe_wave.scan_expired_calls() - scans_at_saturation;

        // Release initial pair and measure full rapid-wave handoff throughput.
        let wave_start = Instant::now();
        release_initial.notify_waiters();
        let drain_deadline = Instant::now() + Duration::from_secs(3);
        while completed_wave.lock().len() < 20 && Instant::now() < drain_deadline {
            sleep(Duration::from_millis(5)).await;
        }
        let wave_elapsed = wave_start.elapsed();
        let ran_payloads = completed_wave.lock().clone();
        app_wave.shutdown().await.expect("wave app shuts down");

        assert_eq!(
            scans_while_saturated, 0,
            "saturated 2-slot JobRunner ran {scans_while_saturated} due scans at 0 free slots"
        );
        assert_eq!(
            peak_active.load(Ordering::Acquire),
            2,
            "expected full 2-slot concurrency without exceeding max_running=2"
        );
        assert_eq!(
            ran_payloads.len(),
            20,
            "all 20 wave jobs must complete rapidly (elapsed={wave_elapsed:?})"
        );
        assert_eq!(
            ran_payloads.into_iter().collect::<BTreeSet<_>>(),
            (1_u64..=20_u64).collect::<BTreeSet<_>>()
        );
        assert!(
            wave_elapsed < Duration::from_secs(2),
            "rapid 20-job handoff across 2 slots stalled (elapsed={wave_elapsed:?})"
        );

        // --- Part B (TRAP-6): put(v1, short TTL) -> sweep -> keep().with_job(j1) -> put(v2, no TTL) -> keep().with_job(j2) ---
        let base_doc = Store::new(InMemoryStore::new());
        let (store1, probe1) = InstrumentedStore::wrap(base_doc.clone());
        let clock = ManualPersistentClock::starting_at(ts(START_MS));
        let jobs_ran = Arc::new(Mutex::new(Vec::<u64>::new()));

        let mut host1 = App::begin()
            .store(store1)
            .open()
            .await
            .expect("host1 starts");
        let jobs1 = host1
            .job_queue(
                JobQueueHosting::<GhostJobs, _>::new(
                    CollectingGhostJobWorker {
                        ran: Arc::clone(&jobs_ran),
                    },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("host1 starts");
        let ghost_doc = host1
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("host1 starts");
        let host1 = host1.ready().await.expect("host1 starts");
        let doc1 = ghost_doc.get("recreate-1");

        // 1. put(v1, short TTL)
        let prev_v1 = doc1
            .ask(PersistGhost {
                version: 1,
                expires: Some(ts(START_MS + 10)),
            })
            .await
            .expect("put(v1) persists");
        assert_eq!(prev_v1, None);

        // 2. Advance clock past TTL and sweep row physically from base store via host2.
        clock
            .advance(Duration::from_millis(20))
            .expect("clock advances past v1 TTL");
        let mut host2 = App::begin()
            .store(base_doc.clone())
            .open()
            .await
            .expect("host2 sweeper starts");
        host2
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("host2 sweeper starts");
        let host2 = host2.ready().await.expect("host2 sweeper starts");
        let ghost_table = probe1
            .table_named(GhostDoc::NAME)
            .expect("ghost table recorded");
        let sweep_deadline = Instant::now() + BOUND;
        loop {
            let entry = base_doc
                .get_entry(&ghost_table, &GhostDoc::key(&String::from("recreate-1")))
                .await
                .expect("base read");
            if entry.is_none() {
                break;
            }
            assert!(Instant::now() < sweep_deadline, "host2 did not sweep v1");
            sleep(Duration::from_millis(2)).await;
        }
        host2.shutdown().await.expect("host2 shuts down");

        // 3. keep().with_job(j1) on still-warm resident after sweep
        let seen_j1 = doc1
            .ask(KeepWithJob {
                queue: jobs1.clone(),
                unique: None,
                payload: 1_001,
            })
            .await
            .expect("keep().with_job(j1) succeeds after sweep");
        assert_eq!(seen_j1, None);

        // 4. put(v2, no TTL) on same warm resident — must expect Absent in 1 GhostDoc write!
        let _clear = probe1.take_recorded_batches();
        let seen_before_v2 = doc1
            .ask(PersistGhost {
                version: 2,
                expires: None,
            })
            .await
            .expect("put(v2, no TTL) succeeds");
        let v2_ghost_batches: Vec<_> = probe1
            .take_recorded_batches()
            .into_iter()
            .filter(|batch| batch.table == ghost_table)
            .collect();
        assert_eq!(seen_before_v2, None);
        assert_eq!(v2_ghost_batches.len(), 1);
        assert_eq!(
            v2_ghost_batches[0].conditions.first().copied(),
            Some(ExpectedEntry::Absent)
        );

        // 5. keep().with_job(j2) on same warm resident — must observe Some(v2) and expect Revision!
        let seen_j2 = doc1
            .ask(KeepWithJob {
                queue: jobs1.clone(),
                unique: None,
                payload: 1_002,
            })
            .await
            .expect("keep().with_job(j2) succeeds over recreated v2");
        let j2_ghost_batches: Vec<_> = probe1
            .take_recorded_batches()
            .into_iter()
            .filter(|batch| batch.table == ghost_table)
            .collect();
        assert_eq!(seen_j2, Some(GhostDoc { version: 2 }));
        assert_eq!(j2_ghost_batches.len(), 1);
        assert!(matches!(
            j2_ghost_batches[0].conditions.first().copied(),
            Some(ExpectedEntry::Revision(_))
        ));

        // 6. Wait for both j1 and j2 to execute, advance clock, and confirm v2 survives sweep.
        let jobs_deadline = Instant::now() + BOUND;
        loop {
            let executed: BTreeSet<u64> = jobs_ran.lock().iter().copied().collect();
            if executed.contains(&1_001) && executed.contains(&1_002) {
                break;
            }
            assert!(
                Instant::now() < jobs_deadline,
                "expected both j1 and j2 to run, got {executed:?}"
            );
            sleep(Duration::from_millis(5)).await;
        }
        clock
            .advance(Duration::from_secs(60))
            .expect("clock advances 60s");
        let mut host3 = App::begin()
            .store(base_doc.clone())
            .open()
            .await
            .expect("host3 sweeper starts");
        host3
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("host3 sweeper starts");
        let host3 = host3.ready().await.expect("host3 sweeper starts");
        sleep(Duration::from_millis(40)).await;
        host3.shutdown().await.expect("host3 shuts down");

        let surviving = doc1.read().await.expect("read v2 after 60s");
        assert_eq!(surviving, Some(GhostDoc { version: 2 }));
        assert_eq!(
            jobs_ran.lock().iter().copied().collect::<BTreeSet<_>>(),
            BTreeSet::from([1_001, 1_002])
        );
        host1.shutdown().await.expect("host1 shuts down cleanly");
    }

    // =========================================================================
    // LOOP 3 JUDGE B FINDINGS A, B, C
    // =========================================================================

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct UpgradePayloadV1 {
        order_id: u64,
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    struct UpgradePayloadV2 {
        order_id: u64,
        #[serde(default)]
        priority_tier: u8,
    }

    struct UpgradeQueueV1;
    impl JobQueueSchema for UpgradeQueueV1 {
        const NAME: &'static str = "upgrade_schema_jobs";
        const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;
        type Payload = UpgradePayloadV1;
    }

    struct UpgradeQueueV2;
    impl JobQueueSchema for UpgradeQueueV2 {
        const NAME: &'static str = "upgrade_schema_jobs";
        const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN.saturating_add(1);
        type Payload = UpgradePayloadV2;
    }

    struct UpgradeWorkerV1;
    impl JobWorker<UpgradeQueueV1> for UpgradeWorkerV1 {
        type Error = Infallible;
        fn run(
            &self,
            _attempt: JobAttempt<UpgradePayloadV1>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            ready(Ok(JobOutcome::Done))
        }
    }

    struct UpgradeWorkerV2 {
        seen: Arc<Mutex<Vec<UpgradePayloadV2>>>,
    }
    impl JobWorker<UpgradeQueueV2> for UpgradeWorkerV2 {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<UpgradePayloadV2>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.seen.lock().push(attempt.payload().clone());
            ready(Ok(JobOutcome::Done))
        }
    }

    #[bombay::test]
    async fn red_witness_loop3_judge_b_a_older_schema_jobs_execute_on_upgraded_replica() {
        let store = Store::new(InMemoryStore::new());
        let start_ts = PersistentTimestamp::from_unix_millis(1_700_000_000_000);
        let clock = ManualPersistentClock::starting_at(start_ts);
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");

        // Replica N (v1) enqueues a job due at +1s and shuts down before it is due.
        let mut app_v1 = App::begin()
            .store(store.clone())
            .open()
            .await
            .expect("v1 app starts");
        let upgrade_queue_v1 = app_v1
            .job_queue(
                JobQueueHosting::<UpgradeQueueV1, _>::new(UpgradeWorkerV1, timings)
                    .clock(clock.clock()),
            )
            .await
            .expect("v1 app starts");
        let app_v1 = app_v1.ready().await.expect("v1 app starts");
        let due_later = JobSchedule::At(
            start_ts
                .checked_add(Duration::from_secs(1))
                .expect("due timestamp"),
        );
        let Enqueued::Created(v1_job_id) = upgrade_queue_v1
            .enqueue(JobDraft::new(UpgradePayloadV1 { order_id: 77 }).scheduled(due_later))
            .await
            .expect("v1 enqueue succeeds")
        else {
            panic!("v1 job must be newly created");
        };
        app_v1.shutdown().await.expect("v1 app shuts down");

        // Replica N+1 (SCHEMA_VERSION = 2) boots, clock advances past +1s, and N+1 must decode
        // and execute the v1 job instead of discarding it as Undecodable!
        let seen_v2 = Arc::new(Mutex::new(Vec::new()));
        let seen_v2_w = Arc::clone(&seen_v2);
        let mut app_v2 = App::begin()
            .store(store)
            .open()
            .await
            .expect("v2 app starts");
        let upgrade_queue_v2 = app_v2
            .job_queue(
                JobQueueHosting::<UpgradeQueueV2, _>::new(
                    UpgradeWorkerV2 { seen: seen_v2_w },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("v2 app starts");
        let app_v2 = app_v2.ready().await.expect("v2 app starts");
        clock
            .advance(Duration::from_secs(2))
            .expect("advance past due");

        let deadline = Instant::now() + BOUND;
        let final_phase = loop {
            let phase = upgrade_queue_v2
                .status(&v1_job_id)
                .await
                .expect("status reads")
                .expect("row retained")
                .row()
                .fields()
                .phase
                .clone();
            if matches!(phase, JobPhase::Done | JobPhase::Discarded(_)) {
                break phase;
            }
            assert!(
                Instant::now() < deadline,
                "v2 runner did not settle v1 job: {phase:?}"
            );
            sleep(Duration::from_millis(5)).await;
        };
        app_v2.shutdown().await.expect("v2 app shuts down");

        assert_eq!(
            (final_phase, seen_v2.lock().clone()),
            (
                JobPhase::Done,
                vec![UpgradePayloadV2 {
                    order_id: 77,
                    priority_tier: 0,
                }],
            ),
            "Replica N+1 (SCHEMA_VERSION = 2) discarded Replica N's v1 job instead of decoding it!"
        );

        // Part A2: Breaking payload shape migration via `.decode_older(...)` + `decode_job_payload`
        {
            #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
            struct BreakingPayloadV3 {
                tagged_order: String,
            }
            struct UpgradeQueueV3;
            impl JobQueueSchema for UpgradeQueueV3 {
                const NAME: &'static str = "upgrade_schema_breaking_jobs";
                const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN.saturating_add(2);
                type Payload = BreakingPayloadV3;
            }
            struct UpgradeQueueBreakingV1;
            impl JobQueueSchema for UpgradeQueueBreakingV1 {
                const NAME: &'static str = "upgrade_schema_breaking_jobs";
                const SCHEMA_VERSION: NonZeroU32 = NonZeroU32::MIN;
                type Payload = u64;
            }
            struct NoopU64Worker;
            impl JobWorker<UpgradeQueueBreakingV1> for NoopU64Worker {
                type Error = Infallible;
                fn run(
                    &self,
                    _attempt: JobAttempt<u64>,
                ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
                    ready(Ok(JobOutcome::Done))
                }
            }
            struct BreakingWorkerV3 {
                seen: Arc<Mutex<Vec<BreakingPayloadV3>>>,
            }
            impl JobWorker<UpgradeQueueV3> for BreakingWorkerV3 {
                type Error = Infallible;
                fn run(
                    &self,
                    attempt: JobAttempt<BreakingPayloadV3>,
                ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
                    self.seen.lock().push(attempt.payload().clone());
                    ready(Ok(JobOutcome::Done))
                }
            }
            fn upcast_v1_to_v3(
                from_version: NonZeroU32,
                bytes: &[u8],
            ) -> Option<BreakingPayloadV3> {
                if from_version.get() == 1 {
                    let raw_id: u64 = decode_job_payload(bytes)?;
                    Some(BreakingPayloadV3 {
                        tagged_order: format!("ord-{raw_id}"),
                    })
                } else {
                    None
                }
            }

            let store_b = Store::new(InMemoryStore::new());
            let clock_b = ManualPersistentClock::starting_at(start_ts);
            let mut app_b1 = App::begin()
                .store(store_b.clone())
                .open()
                .await
                .expect("b1 starts");
            let upgrade_queue_breaking_v1 = app_b1
                .job_queue(
                    JobQueueHosting::<UpgradeQueueBreakingV1, _>::new(NoopU64Worker, timings)
                        .clock(clock_b.clock()),
                )
                .await
                .expect("b1 starts");
            let app_b1 = app_b1.ready().await.expect("b1 starts");
            let due_b = JobSchedule::At(
                start_ts
                    .checked_add(Duration::from_secs(1))
                    .expect("due timestamp"),
            );
            let Enqueued::Created(b_job_id) = upgrade_queue_breaking_v1
                .enqueue(JobDraft::new(909_u64).scheduled(due_b))
                .await
                .expect("b1 enqueues")
            else {
                panic!("b1 job created");
            };
            app_b1.shutdown().await.expect("b1 shuts down");

            let seen_v3 = Arc::new(Mutex::new(Vec::new()));
            let seen_v3_w = Arc::clone(&seen_v3);
            let mut app_b3 = App::begin().store(store_b).open().await.expect("b3 starts");
            let upgrade_queue_v3 = app_b3
                .job_queue(
                    JobQueueHosting::<UpgradeQueueV3, _>::new(
                        BreakingWorkerV3 { seen: seen_v3_w },
                        timings,
                    )
                    .decode_older(upcast_v1_to_v3)
                    .clock(clock_b.clock()),
                )
                .await
                .expect("b3 starts");
            let app_b3 = app_b3.ready().await.expect("b3 starts");
            clock_b
                .advance(Duration::from_secs(2))
                .expect("advance past due");
            let deadline_b = Instant::now() + BOUND;
            let phase_b3 = loop {
                let phase = upgrade_queue_v3
                    .status(&b_job_id)
                    .await
                    .expect("status reads")
                    .expect("row retained")
                    .row()
                    .fields()
                    .phase
                    .clone();
                if matches!(phase, JobPhase::Done | JobPhase::Discarded(_)) {
                    break phase;
                }
                assert!(Instant::now() < deadline_b, "b3 did not settle");
                sleep(Duration::from_millis(5)).await;
            };
            app_b3.shutdown().await.expect("b3 shuts down");
            assert_eq!(
                (phase_b3, seen_v3.lock().clone()),
                (
                    JobPhase::Done,
                    vec![BreakingPayloadV3 {
                        tagged_order: String::from("ord-909"),
                    }],
                )
            );
        }
    }

    struct UncertainSurvivalQueue;
    impl JobQueueSchema for UncertainSurvivalQueue {
        const NAME: &'static str = "uncertain_survival_jobs";
        type Payload = u64;
    }

    struct UncertainSurvivalWorker {
        runs: Arc<Mutex<Vec<(u64, u32, PriorAttempt)>>>,
    }
    impl JobWorker<UncertainSurvivalQueue> for UncertainSurvivalWorker {
        type Error = Infallible;
        fn run(
            &self,
            attempt: JobAttempt<u64>,
        ) -> impl Future<Output = Result<JobOutcome, Infallible>> + Send {
            self.runs
                .lock()
                .push((*attempt.payload(), attempt.attempt().get(), attempt.prior()));
            ready(Ok(JobOutcome::Done))
        }
    }

    #[bombay::test]
    async fn red_witness_loop3_judge_b_b_uncertain_commit_keeps_runner_and_sweeper_alive() {
        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        let start_ts = PersistentTimestamp::from_unix_millis(1_700_000_000_000);
        let clock = ManualPersistentClock::starting_at(start_ts);
        let timings = JobTimings::standard(Duration::from_secs(2)).expect("valid timings");
        let runs = Arc::new(Mutex::new(Vec::new()));
        let runs_w = Arc::clone(&runs);

        let mut app = App::begin().store(store).open().await.expect("app starts");
        let ghost_doc = app
            .durable_state(DurableStateHosting::<GhostDoc>::new().clock(clock.clock()))
            .await
            .expect("app starts");
        let uncertain_survival_queue = app
            .job_queue(
                JobQueueHosting::<UncertainSurvivalQueue, _>::new(
                    UncertainSurvivalWorker { runs: runs_w },
                    timings,
                )
                .clock(clock.clock()),
            )
            .await
            .expect("app starts");
        let app = app.ready().await.expect("app starts");

        // 1. Seed a due-soon job and fault its claim commit with CommitUnknownLostAnswer:
        //    the claim lands in storage, the runner gets Uncertain, must NOT execute the
        //    unconfirmed claim, and MUST STAY ALIVE to reclaim it once the lease expires!
        let due_at = JobSchedule::At(
            start_ts
                .checked_add(Duration::from_millis(50))
                .expect("due timestamp"),
        );
        let _enq1 = uncertain_survival_queue
            .enqueue(JobDraft::new(10).scheduled(due_at))
            .await
            .expect("enqueue 10");
        probe.push_commit_table_fault(TableFault::CommitUnknownLostAnswer);
        clock
            .advance(Duration::from_millis(100))
            .expect("advance to claim");
        sleep(Duration::from_millis(80)).await;
        let runs_during_uncertain_lease = runs.lock().len();

        // Advance past lease + clock skew so the SAME live JobRunner reclaims job 10!
        clock
            .advance(timings.lease() + timings.max_clock_skew() + Duration::from_secs(1))
            .expect("advance past lease");
        let _enq2 = uncertain_survival_queue
            .enqueue(JobDraft::new(20))
            .await
            .expect("enqueue 20");

        // 2. Also fault StateSweeper's delete commit with CommitUnknownLostWrite and verify
        //    StateSweeper stays alive to sweep expired rows afterward!
        let doc = ghost_doc.get(String::from("swept-1"));
        let _saved = doc
            .ask(PersistGhost {
                version: 1,
                expires: Some(
                    clock
                        .clock()
                        .now()
                        .checked_add(Duration::from_millis(50))
                        .expect("doc expiry"),
                ),
            })
            .await
            .expect("write short-ttl state");
        probe.push_commit_table_fault(TableFault::CommitUnknownLostWrite);
        clock
            .advance(Duration::from_secs(5))
            .expect("advance past doc ttl");
        sleep(Duration::from_millis(120)).await;
        clock
            .advance(Duration::from_secs(5))
            .expect("advance for second sweep");

        let deadline = Instant::now() + Duration::from_secs(2);
        while runs.lock().len() < 2 {
            if Instant::now() >= deadline {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        let mut observed_runs = runs.lock().clone();
        observed_runs.sort_by_key(|(id, _, _)| *id);
        let report = app
            .shutdown_with_report()
            .await
            .expect("clean shutdown under ReturnErrorOnly");
        let store_fault_count = report
            .followers()
            .iter()
            .filter(|f| f.end() == Some(bombay::FollowerEndKind::StoreFault))
            .count();

        assert_eq!(
            (
                runs_during_uncertain_lease,
                observed_runs,
                store_fault_count
            ),
            (
                0,
                vec![
                    (10, 2, PriorAttempt::Unresolved),
                    (20, 1, PriorAttempt::Resolved),
                ],
                0,
            ),
            "Transient CommitUnknown killed followers under ReturnErrorOnly: store_fault_count={store_fault_count}"
        );
    }

    #[cfg(feature = "remote")]
    struct RemoteThenIntakeQueue;
    #[cfg(feature = "remote")]
    impl JobQueueSchema for RemoteThenIntakeQueue {
        const NAME: &'static str = "remote_then_intake_jobs";
        type Payload = TimerPayload;
    }

    #[cfg(feature = "remote")]
    struct RemoteThenIntakeSource;
    #[cfg(feature = "remote")]
    impl JobSource<RemoteThenIntakeQueue> for RemoteThenIntakeSource {
        type Event = TimerEvent;
        fn changes(
            &self,
            event: &ProjectedEvent<TimerEvent>,
        ) -> impl IntoIterator<Item = JobChange<RemoteThenIntakeQueue>> {
            match &event.event {
                TimerEvent::TimerArmed { amount } => {
                    Some(JobChange::Enqueue(JobDraft::new(TimerPayload {
                        entity_id: String::from("t1"),
                        amount: *amount,
                    })))
                }
                TimerEvent::TimerCancelled | TimerEvent::TimerFired { .. } | TimerEvent::Marker => {
                    None
                }
            }
        }
    }

    #[cfg(feature = "remote")]
    #[derive(Clone)]
    struct RemoteTimerPeerResolver(NodeAid);
    #[cfg(feature = "remote")]
    impl JobPeerResolver<RemoteThenIntakeQueue> for RemoteTimerPeerResolver {
        type Error = Infallible;
        fn resolve(
            &self,
            _attempt: &JobAttempt<TimerPayload>,
        ) -> impl Future<Output = Result<ResolvedJobPeer, Infallible>> + Send {
            ready(Ok(ResolvedJobPeer::new(self.0.clone())))
        }
    }

    #[cfg(feature = "remote")]
    struct RemoteUncertainThenIntakeWorker {
        transport: ZenohJobTransport<SimulatedMeshIdentity, RemoteTimerPeerResolver>,
        entities: Entities<TimerEntity>,
        observed: Arc<Mutex<Vec<(u32, PriorAttempt)>>>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[cfg(feature = "remote")]
    impl JobWorker<RemoteThenIntakeQueue> for RemoteUncertainThenIntakeWorker {
        type Error = EntityError<TimerEntity>;
        async fn run(&self, attempt: JobAttempt<TimerPayload>) -> Result<JobOutcome, Self::Error> {
            let num = attempt.attempt().get();
            self.observed.lock().push((num, attempt.prior()));
            let delivery = attempt.delivery().clone();
            let payload = attempt.payload().clone();
            if num == 1 {
                // Step 1: Remote dispatch returns Uncertain -> sets attempt evidence to Unresolved!
                let _remote_outcome =
                    JobWorker::<RemoteThenIntakeQueue>::run(&self.transport, attempt)
                        .await
                        .expect("transport returns Ok(Retry) while recording Uncertain evidence");
                self.entered.notify_one();
                self.release.notified().await;
                // Step 2: Subsequent own-entity handle_job hits IntakeBehind and returns Err via `?`.
                let _applied = self
                    .entities
                    .get(payload.entity_id)
                    .handle_job(&delivery, FireTimer(payload.amount))
                    .await?;
                return Ok(JobOutcome::Done);
            }
            let _applied = self
                .entities
                .get(payload.entity_id)
                .handle_job(&delivery, FireTimer(payload.amount))
                .await?;
            Ok(JobOutcome::Done)
        }
    }

    #[cfg(feature = "remote")]
    #[bombay::test(worker_threads = 2)]
    async fn red_witness_loop3_judge_b_c_intake_behind_conserves_remote_attempt_uncertainty() {
        let sender_aid: NodeAid = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid sender AID");
        let receiver_aid: NodeAid = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("valid receiver AID");
        let dep = DeploymentId::try_from(Box::<str>::from("judge-b-c")).expect("valid deployment");
        let [listen_addr] = reserve_localhost_addresses::<1>();
        let tls_addr = format!("tls/{listen_addr}");
        let receiver_net = configuration(&tls_addr, &EndpointRole::Receiver);
        let sender_net = configuration(&tls_addr, &EndpointRole::Caller);

        let receiver_app = App::begin()
            .test_identity(SimulatedMeshIdentity::new(
                receiver_aid.clone(),
                dep.clone(),
                receiver_net,
                0x2899,
            ))
            .open()
            .await
            .expect("receiver starts");
        let receiver_mesh = receiver_app.mesh_control();
        let receiver_app = receiver_app.ready().await.expect("receiver starts");
        let queue_name =
            bombay::ports::job::JobQueueName::new(RemoteThenIntakeQueue::NAME).expect("valid");
        let exposure = receiver_mesh
            .expose_jobs(
                &queue_name,
                ScriptedRemoteResponder {
                    first_outcome: JobDeliveryOutcome::Uncertain,
                    calls: AtomicUsize::new(0),
                },
            )
            .await
            .expect("expose jobs");

        let base = Store::new(InMemoryStore::new());
        let (store, probe) = InstrumentedStore::wrap(base);
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_w = Arc::clone(&observed);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let entered_w = Arc::clone(&entered);
        let release_w = Arc::clone(&release);
        let timings = JobTimings::standard(Duration::from_secs(5)).expect("valid timings");
        let retry = RetryPolicy::new(
            Duration::from_millis(5),
            Duration::from_millis(10),
            1.0,
            nz32(4),
        )
        .expect("valid retry");
        let target_aid = receiver_aid.clone();

        let mut sender_app = App::begin()
            .store(store)
            .test_identity(SimulatedMeshIdentity::new(
                sender_aid, dep, sender_net, 0x2899,
            ))
            .open()
            .await
            .expect("sender starts");
        let timer_entities = sender_app
            .entity(TimerEntity.family(proto("timers")))
            .await
            .expect("sender starts");
        sender_app
            .job_queue({
                let transport = sender_app
                    .mesh_control()
                    .job_transport(RemoteTimerPeerResolver(target_aid))
                    .with_timeout(Duration::from_secs(3))
                    .expect("timeout");
                let entities = timer_entities.clone();
                JobQueueHosting::<RemoteThenIntakeQueue, _>::new(
                    RemoteUncertainThenIntakeWorker {
                        transport,
                        entities,
                        observed: observed_w,
                        entered: entered_w,
                        release: release_w,
                    },
                    timings,
                )
                .fed_by(&timer_entities, RemoteThenIntakeSource)
                .retry(retry)
            })
            .await
            .expect("sender starts");
        let sender_app = sender_app.ready().await.expect("sender starts");

        let _armed = timer_entities
            .get("t1")
            .handle(ArmTimer(50))
            .await
            .expect("arm commits");
        timeout(BOUND, entered.notified())
            .await
            .expect("attempt 1 entered");
        probe.hold_intake();
        let _marked = timer_entities
            .get("t1")
            .handle(AddMarker)
            .await
            .expect("marker commits");
        release.notify_one();
        sleep(Duration::from_millis(450)).await;
        probe.release_intake();

        let deadline = Instant::now() + BOUND;
        loop {
            let state = timer_entities.get("t1").state().await.expect("state reads");
            if state.fired_count == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "timer did not recover");
            sleep(Duration::from_millis(5)).await;
        }
        let observed_runs = observed.lock().clone();
        sender_app.shutdown().await.expect("sender shuts down");
        exposure.withdraw().await.expect("exposure withdraws");
        receiver_app.shutdown().await.expect("receiver shuts down");

        assert!(
            observed_runs.len() >= 2,
            "expected at least 2 attempts after IntakeBehind retry: {observed_runs:?}"
        );
        assert_eq!(observed_runs[0], (1, PriorAttempt::Resolved));
        for (_, prior) in &observed_runs[1..] {
            assert_eq!(
                *prior,
                PriorAttempt::Unresolved,
                "IntakeBehind erased PriorAttempt::Unresolved recorded by remote Uncertain dispatch: {observed_runs:?}"
            );
        }
    }
}
