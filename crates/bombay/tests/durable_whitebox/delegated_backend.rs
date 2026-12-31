//! Store traits a fault-injecting test store passes on unchanged.
//!
//! An application hosts an entity only on a backend that also keeps checkpoints,
//! snapshots and tables. A decorator that disturbs one operation of an in-memory store
//! implements that operation itself and delegates the rest here.

#![allow(
    unused_macros,
    reason = "integration tests compile their shared support independently"
)]

use bombay_durable_drivers::memory::InMemoryStore;

/// A decorator whose undisturbed operations run on one in-memory store.
pub(crate) trait OverMemory {
    fn memory(&self) -> &InMemoryStore;
}

/// Delegate the wake-ups, checkpoints, readable head, snapshots and tables of an
/// [`OverMemory`] store.
macro_rules! delegate_durable_backend {
    ($store:ty) => {
        impl ::mnesis_store::WakeSource for $store {
            type Registration =
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::WakeSource>::Registration;
            type Error =
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::WakeSource>::Error;

            fn register(&self, stream: Option<&[u8]>) -> Result<Self::Registration, Self::Error> {
                ::mnesis_store::WakeSource::register(self.memory(), stream)
            }

            fn wake(&self, stream: &[u8]) {
                ::mnesis_store::WakeSource::wake(self.memory(), stream);
            }
        }

        impl
            ::mnesis_store::checkpoint::CheckpointStore<
                Vec<u8>,
                ::bombay_durable_drivers::memory::InMemoryAllPos,
            > for $store
        {
            type Error = ::bombay_durable_drivers::memory::InMemoryStoreError;

            async fn hydrate_checkpoint(
                &self,
                id: &impl ::mnesis::Id,
                schema_version: ::core::num::NonZeroU32,
            ) -> Result<
                ::mnesis_store::checkpoint::CheckpointHydrated<
                    Vec<u8>,
                    ::bombay_durable_drivers::memory::InMemoryAllPos,
                >,
                Self::Error,
            > {
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::checkpoint::CheckpointStore<Vec<u8>, ::bombay_durable_drivers::memory::InMemoryAllPos>>::hydrate_checkpoint(
                    self.memory(),
                    id,
                    schema_version,
                )
                .await
            }

            async fn commit_checkpoint(
                &self,
                id: &impl ::mnesis::Id,
                write: ::mnesis_store::checkpoint::CheckpointWrite<
                    '_,
                    Vec<u8>,
                    ::bombay_durable_drivers::memory::InMemoryAllPos,
                >,
            ) -> Result<
                ::core::num::NonZeroU64,
                ::mnesis_store::checkpoint::CheckpointError<Self::Error>,
            > {
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::checkpoint::CheckpointStore<Vec<u8>, ::bombay_durable_drivers::memory::InMemoryAllPos>>::commit_checkpoint(
                    self.memory(),
                    id,
                    write,
                )
                .await
            }
        }

        impl ::mnesis_store::AllWatermarkStore for $store {
            async fn await_readable_head(
                &self,
            ) -> Result<
                Option<<Self as ::mnesis_store::RawEventStore>::AllPosition>,
                <Self as ::mnesis_store::RawEventStore>::Error,
            > {
                let head =
                    ::mnesis_store::AllWatermarkStore::await_readable_head(self.memory()).await?;
                Ok(head)
            }
        }

        impl ::mnesis_store::state::SnapshotStore<Vec<u8>, ::mnesis::Version> for $store {
            type Error = ::bombay_durable_drivers::memory::InMemoryStoreError;

            async fn hydrate(
                &self,
                id: &impl ::mnesis::Id,
                schema_version: ::core::num::NonZeroU32,
            ) -> Result<
                ::mnesis_store::state::Hydrated<Vec<u8>, ::mnesis::Version>,
                Self::Error,
            > {
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::state::SnapshotStore<Vec<u8>, ::mnesis::Version>>::hydrate(self.memory(), id, schema_version)
                    .await
            }

            async fn commit(
                &self,
                id: &impl ::mnesis::Id,
                schema_version: ::core::num::NonZeroU32,
                position: ::mnesis::Version,
                state: &Vec<u8>,
            ) -> Result<(), Self::Error> {
                <::bombay_durable_drivers::memory::InMemoryStore as ::mnesis_store::state::SnapshotStore<Vec<u8>, ::mnesis::Version>>::commit(
                    self.memory(),
                    id,
                    schema_version,
                    position,
                    state,
                )
                .await
            }
        }

        impl ::mnesis_store::table::StateTableStore for $store {
            type Error = ::bombay_durable_drivers::memory::InMemoryStoreError;

            async fn get_entry(
                &self,
                table: &impl ::mnesis::Id,
                key: &::mnesis_store::table::TableKey,
            ) -> Result<
                Option<::mnesis_store::table::TableEntry>,
                ::mnesis_store::table::TableError<Self::Error>,
            > {
                ::mnesis_store::table::StateTableStore::get_entry(self.memory(), table, key).await
            }

            async fn scan_entries(
                &self,
                table: &impl ::mnesis::Id,
                range: &::mnesis_store::table::TableRange,
                limit: ::mnesis_store::table::ScanLimit,
            ) -> Result<
                ::mnesis_store::table::TablePage,
                ::mnesis_store::table::TableError<Self::Error>,
            > {
                ::mnesis_store::table::StateTableStore::scan_entries(self.memory(), table, range, limit).await
            }

            async fn scan_expired_entries(
                &self,
                table: &impl ::mnesis::Id,
                as_of: ::mnesis_store::table::ExpiryTick,
                after: Option<&::mnesis_store::table::ExpiredCursor>,
                limit: ::mnesis_store::table::ScanLimit,
            ) -> Result<
                ::mnesis_store::table::ExpiredPage,
                ::mnesis_store::table::TableError<Self::Error>,
            > {
                ::mnesis_store::table::StateTableStore::scan_expired_entries(self.memory(), table, as_of, after, limit)
                    .await
            }

            async fn commit_table_batch(
                &self,
                table: &impl ::mnesis::Id,
                batch: &::mnesis_store::table::TableBatch,
            ) -> Result<
                ::mnesis_store::table::CommittedBatch,
                ::mnesis_store::table::TableError<Self::Error>,
            > {
                ::mnesis_store::table::StateTableStore::commit_table_batch(self.memory(), table, batch).await
            }

            async fn commit_table_batches(
                &self,
                tables: &[::mnesis_store::table::ScopedTableBatch<'_>],
            ) -> Result<
                Vec<::mnesis_store::table::CommittedBatch>,
                ::mnesis_store::table::TableBatchesError<Self::Error>,
            > {
                ::mnesis_store::table::StateTableStore::commit_table_batches(self.memory(), tables).await
            }

            fn point_lock_keys(&self) -> Option<::core::num::NonZeroUsize> {
                ::mnesis_store::table::StateTableStore::point_lock_keys(self.memory())
            }
        }

        impl
            ::mnesis_store::table::AtomicProjectionStore<
                ::bombay_durable_drivers::memory::InMemoryAllPos,
            > for $store
        {
            async fn commit_checkpoint_with_tables(
                &self,
                checkpoint_id: &impl ::mnesis::Id,
                checkpoint: ::mnesis_store::checkpoint::CheckpointWrite<
                    '_,
                    Vec<u8>,
                    ::bombay_durable_drivers::memory::InMemoryAllPos,
                >,
                tables_to_clear: &[&::mnesis_store::StreamKey],
                tables: &[::mnesis_store::table::ScopedTableBatch<'_>],
            ) -> Result<
                ::core::num::NonZeroU64,
                ::mnesis_store::table::AtomicCheckpointError<
                    <Self as ::mnesis_store::table::StateTableStore>::Error,
                >,
            > {
                ::mnesis_store::table::AtomicProjectionStore::commit_checkpoint_with_tables(
                        self.memory(),
                        checkpoint_id,
                        checkpoint,
                        tables_to_clear,
                        tables,
                    )
                    .await
            }
        }
    };
}
