//! Faults of the state tables, checkpoints and wakes a job queue stands on.

use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use mnesis::{Id, Version};
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
    ExpiredPage, ExpiryTick, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
};
use mnesis_store::{AllWatermarkStore, StreamKey, WakeSource};

use crate::durable::DurableStoreBackend;

use super::{FaultMode, FaultyPolicyInbox, inner_failure};

type TableCause<Backend> = <Backend as StateTableStore>::Error;

impl<Backend: DurableStoreBackend> AllWatermarkStore for FaultyPolicyInbox<Backend> {
    async fn await_readable_head(&self) -> Result<Option<Self::AllPosition>, Self::Error> {
        self.inner
            .raw()
            .await_readable_head()
            .await
            .map_err(inner_failure)
    }
}

impl<Backend: DurableStoreBackend> WakeSource for FaultyPolicyInbox<Backend> {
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

impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for FaultyPolicyInbox<Backend> {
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

impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
    for FaultyPolicyInbox<Backend>
{
    type Error = TableCause<Backend>;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, Backend::AllPosition>, TableCause<Backend>> {
        let mut hydrated = self
            .inner
            .raw()
            .hydrate_checkpoint(id, schema_version)
            .await?;
        // A head that cannot be read leaves the answer true, so the store simply
        // shows no fault on this call.
        if self.fault == FaultMode::ReportIntakeCaughtUp
            && let CheckpointHydrated::Found { position, .. } = &mut hydrated
            && let Ok(Some(head)) = self.inner.raw().await_readable_head().await
        {
            *position = head;
        }
        Ok(hydrated)
    }

    fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
    ) -> impl Future<Output = Result<NonZeroU64, CheckpointError<TableCause<Backend>>>> + Send {
        self.inner.raw().commit_checkpoint(id, write)
    }
}

/// `batch` with every precondition on a row's revision left out.
fn without_revision_conditions(batch: &TableBatch) -> TableBatch {
    let mut rebuilt = TableBatch::builder();
    for condition in batch.conditions() {
        if !matches!(condition.expected, ExpectedEntry::Revision(_)) {
            rebuilt.expect(condition.key.clone(), condition.expected);
        }
    }
    for mutation in batch.mutations() {
        match mutation.clone() {
            TableMutation::Put {
                key,
                value,
                expiry: Some(expiry),
            } => rebuilt.put_expiring(key, value, expiry),
            TableMutation::Put {
                key,
                value,
                expiry: None,
            } => rebuilt.put(key, value, None),
            TableMutation::Delete { key } => rebuilt.delete(key),
            TableMutation::DeleteRange { range } => rebuilt.delete_range(range),
        };
    }
    // Leaving conditions out of a valid batch keeps it valid. If the store ever
    // disagreed, the batch would go through unfaulted and its law would say so.
    rebuilt.build().unwrap_or_else(|_refused| batch.clone())
}

/// The revision a claim, renewal or settlement was prepared against.
fn conditioned_revision(batch: &TableBatch) -> Option<NonZeroU64> {
    batch
        .conditions()
        .iter()
        .find_map(|condition| match condition.expected {
            ExpectedEntry::Revision(revision) => Some(revision),
            _ => None,
        })
}

/// `tables` as the store will really apply them.
struct RelaxedTables<'tables> {
    tables: &'tables [ScopedTableBatch<'tables>],
    batches: Vec<TableBatch>,
}

impl<'tables> RelaxedTables<'tables> {
    fn new(tables: &'tables [ScopedTableBatch<'tables>]) -> Self {
        Self {
            tables,
            batches: tables
                .iter()
                .map(|scoped| without_revision_conditions(scoped.batch))
                .collect(),
        }
    }

    fn scoped(&self) -> Vec<ScopedTableBatch<'_>> {
        self.tables
            .iter()
            .zip(&self.batches)
            .map(|(scoped, batch)| ScopedTableBatch {
                table: scoped.table,
                batch,
            })
            .collect()
    }
}

impl<Backend: DurableStoreBackend> StateTableStore for FaultyPolicyInbox<Backend> {
    type Error = TableCause<Backend>;

    fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> impl Future<Output = Result<Option<TableEntry>, TableError<TableCause<Backend>>>> + Send
    {
        self.inner.raw().get_entry(table, key)
    }

    fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> impl Future<Output = Result<TablePage, TableError<TableCause<Backend>>>> + Send {
        self.inner.raw().scan_entries(table, range, limit)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<TableCause<Backend>>> {
        let last = if self.fault == FaultMode::ExpiryExclusive {
            as_of.as_raw().checked_sub(1).map(ExpiryTick::from_raw)
        } else {
            Some(as_of)
        };
        let Some(last) = last else {
            return Ok(ExpiredPage {
                entries: Vec::new(),
                next_after: None,
            });
        };
        self.inner
            .raw()
            .scan_expired_entries(table, last, after, limit)
            .await
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<TableCause<Backend>>> {
        if self.fault == FaultMode::DropJobClaimWrite
            && let Some(revision) = conditioned_revision(batch)
        {
            return Ok(CommittedBatch {
                deleted_entries: 0,
                last_revision: Some(revision),
            });
        }
        if self.fault == FaultMode::IgnoreRowRevision {
            let relaxed = without_revision_conditions(batch);
            return self.inner.raw().commit_table_batch(table, &relaxed).await;
        }
        self.inner.raw().commit_table_batch(table, batch).await
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<TableCause<Backend>>> {
        if self.fault == FaultMode::DropJobClaimWrite
            && tables
                .iter()
                .any(|scoped| conditioned_revision(scoped.batch).is_some())
        {
            return Ok(tables
                .iter()
                .map(|scoped| CommittedBatch {
                    deleted_entries: 0,
                    last_revision: conditioned_revision(scoped.batch),
                })
                .collect());
        }
        if self.fault == FaultMode::IgnoreRowRevision {
            let relaxed = RelaxedTables::new(tables);
            return self
                .inner
                .raw()
                .commit_table_batches(&relaxed.scoped())
                .await;
        }
        self.inner.raw().commit_table_batches(tables).await
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.inner.raw().point_lock_keys()
    }
}

impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
    for FaultyPolicyInbox<Backend>
{
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<TableCause<Backend>>> {
        let store = self.inner.raw();
        match self.fault {
            FaultMode::DropJobRowsFromCheckpointCommit => {
                store
                    .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, &[])
                    .await
            }
            FaultMode::IgnoreRowRevision => {
                let relaxed = RelaxedTables::new(tables);
                store
                    .commit_checkpoint_with_tables(
                        checkpoint_id,
                        checkpoint,
                        tables_to_clear,
                        &relaxed.scoped(),
                    )
                    .await
            }
            _ => {
                store
                    .commit_checkpoint_with_tables(
                        checkpoint_id,
                        checkpoint,
                        tables_to_clear,
                        tables,
                    )
                    .await
            }
        }
    }
}
