//! Adversarial Red-Team suite for Bombay v0.28.0 Cycle B:
//! - Section 1: Zero-shared-code `BTreeMap` `proptest` (`cases = 256`) reference models for
//!   Snapper Actor PACT `running.transaction()` + `running.table_transaction()` and
//!   `ClusterSharded` `jumphash` placement, routing, handoff, and fencing.
//! - Section 2: `StepwiseCancelRunner` (`assert_cancellation_safe`) poll-by-poll future-drop
//!   torture across `running.transaction()`, `running.table_transaction()`, `ask_routed`,
//!   `handle_routed`, and `OpenApp` phased startup.
//! - Section 3: Multi-entity transaction lock-release across every failure mode.
//! - Section 4: Deterministic `red_witness_*` failing reproductions for Attacks A-F and
//!   supplemental runtime/entity/durable/application/driver traps (`TRAP-F1-*`, `TRAP-F2-18`).
#![cfg(all(feature = "durable", feature = "remote"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "adversarial verification suite asserts exact outcomes"
)]

mod application_support;
mod scripted_store;

use core::alloc::{GlobalAlloc, Layout};
use core::cell::Cell;
use core::convert::Infallible;
use core::future::{Future, poll_fn, ready};
use core::mem::size_of;
use core::num::{NonZeroU16, NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::pin;
use core::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
use core::task::Poll;
use core::time::Duration;
use std::alloc::System;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, set_hook, take_hook};
use std::sync::Arc;
use std::thread;

use application_support::{retired_clean, within};
use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedDelivery,
    EstablishedRecipient, InterpreterRequests, MessageProtocol, Never, NoBirths, NoSends, User,
};
use behavior_actors::routing::{Batch, BatchLimits};
use behavior_actors::{DeliveryRoute, FinalizeOnShutdown, StopOnShutdown};
use bombay::actors::ActorExt;
use bombay::durable::{
    Decision, DurableStateError, Entities, Hosted, IntakeStart, ProjectedEvent,
    ProjectionSchemaPolicy, ProjectionStatus, ProjectionTables, ProtocolName, RoutedCommand,
    RoutedStateCommand, SagaHosting, ShardCount, ShardLeaseConfig, ShardRefusal, StateEntities,
    StateTableSchema, StoreConfig, TableChangeset, TableProjectionHosting, TableProjectionOwner,
    TableProjector, TableRow, TransactionError, WorkspaceError,
};
use bombay::ports::job::{ManualPersistentClock, PersistentTimestamp};
use bombay::prelude::*;
use bombay::remote::{ConnectionEndpoints, DeploymentId, Network, NodeAid};
use bombay::testing::SimulatedMeshIdentity;
use bombay::{
    BatchedCall, CallError, MailboxCapacity, MethodCalls, RatePolicy, Reply, ReplyToCaller,
    RuntimeConfig, ShutdownBudget, StartupError, VirtualActorPolicy, VirtualActorsSpec, calls,
    run_test, run_test_with, yield_now,
};
use bombay_durable_drivers::memory::{InMemorySnapshotStore, InMemoryStore};
use bombay_test_support::assert_cancellation_safe;
use futures_util::stream::MapErr;
use futures_util::{FutureExt, TryStreamExt};
use jumphash::JumpHasher;
use mnesis::{AggregateState, DomainEvent, Events, Handle, Id, Message, React, Saga, Version};
use mnesis_store::bytes::Bytes;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointStore, CheckpointWrite,
};
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandWrite,
    GuardedCommit, GuardedWrite, InboxError, PolicyChange, PolicyInbox, PolicyRead, PolicyRevision,
    PolicyValue,
};
use mnesis_store::state::{Hydrated, SnapshotStore};
use mnesis_store::table::{
    AtomicCheckpointError, AtomicProjectionStore, CommittedBatch, ExpectedEntry, ExpiredCursor,
    ExpiredPage, ExpiryTick, ManualClock, ScanLimit, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchesError, TableEntry, TableError, TableKey, TableMutation, TablePage, TableRange,
};
use mnesis_store::{
    AllWatermarkStore, AppendError, ErrorProvenance, PendingBatch, RawEventStore, Store,
    StoreError, StreamKey, WakeSource,
};
use parking_lot::Mutex;
use proptest::prelude::*;
use proptest::test_runner::{Config as ProptestRunnerConfig, TestRunner};
use scripted_store::{ScriptedStore, WriteFault};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep, timeout};

// =============================================================================
// Per-Tag Thread-Scoped Global Allocator for Leak Witnesses (`TRAP-F1-1`, `TRAP-F1-6`)
// =============================================================================

const TAG_SLOTS: usize = 8;

struct TaggedSystemAlloc {
    live_by_tag: [AtomicIsize; TAG_SLOTS],
}

impl TaggedSystemAlloc {
    const fn new() -> Self {
        Self {
            live_by_tag: [
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
                AtomicIsize::new(0),
            ],
        }
    }

    fn live_bytes(&self, tag: usize) -> isize {
        self.live_by_tag[tag % TAG_SLOTS].load(Ordering::SeqCst)
    }

    fn record_delta(&self, tag: usize, delta: isize) {
        if tag != 0 {
            let slot = tag % TAG_SLOTS;
            self.live_by_tag[slot].fetch_add(delta, Ordering::SeqCst);
        }
    }
}

#[global_allocator]
static TAGGED_ALLOC: TaggedSystemAlloc = TaggedSystemAlloc::new();

thread_local! {
    static CURRENT_ALLOC_TAG: Cell<usize> = const { Cell::new(0) };
}

struct AllocTagScope {
    previous: usize,
}

impl AllocTagScope {
    fn enter(tag: usize) -> Self {
        let previous = CURRENT_ALLOC_TAG.with(|cell| cell.replace(tag));
        Self { previous }
    }
}

impl Drop for AllocTagScope {
    fn drop(&mut self) {
        CURRENT_ALLOC_TAG.with(|cell| cell.set(self.previous));
    }
}

const fn pad_for(layout: Layout) -> usize {
    if layout.align() > 16 {
        layout.align()
    } else {
        16
    }
}

const TAG_BYTES: usize = size_of::<usize>();

// SAFETY: Every pointer returned by `alloc` / `alloc_zeroed` / `realloc` is offset by
// `pad = layout.align().max(16)` (a power of two >= 16 and >= `layout.align()`), keeping
// the `TAG_BYTES` header at `user_ptr - TAG_BYTES` disjoint from the caller's bytes.
unsafe impl GlobalAlloc for TaggedSystemAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pad = pad_for(layout);
        let Some(total) = pad.checked_add(layout.size()) else {
            return core::ptr::null_mut();
        };
        let Ok(padded) = Layout::from_size_align(total, pad) else {
            return core::ptr::null_mut();
        };
        // SAFETY: `padded` has non-zero size (`pad >= 16`).
        let base = unsafe { System.alloc(padded) };
        if base.is_null() {
            return base;
        }
        let tag = CURRENT_ALLOC_TAG.try_with(Cell::get).unwrap_or(0);
        // SAFETY: `base` points to `total >= pad >= 16` allocated bytes aligned to `pad >= 16`.
        let user = unsafe { base.add(pad) };
        // SAFETY: `user.sub(TAG_BYTES)` lies inside the `pad` header with alignment-1 byte array write.
        unsafe {
            user.sub(TAG_BYTES)
                .cast::<[u8; TAG_BYTES]>()
                .write(tag.to_ne_bytes());
        }
        if let Ok(bytes) = isize::try_from(layout.size()) {
            self.record_delta(tag, bytes);
        }
        user
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pad = pad_for(layout);
        let Some(total) = pad.checked_add(layout.size()) else {
            return core::ptr::null_mut();
        };
        let Ok(padded) = Layout::from_size_align(total, pad) else {
            return core::ptr::null_mut();
        };
        // SAFETY: `padded` has non-zero size (`pad >= 16`).
        let base = unsafe { System.alloc_zeroed(padded) };
        if base.is_null() {
            return base;
        }
        let tag = CURRENT_ALLOC_TAG.try_with(Cell::get).unwrap_or(0);
        // SAFETY: `base` points to `total >= pad >= 16` zeroed bytes.
        let user = unsafe { base.add(pad) };
        // SAFETY: `user.sub(TAG_BYTES)` lies inside the `pad` header.
        unsafe {
            user.sub(TAG_BYTES)
                .cast::<[u8; TAG_BYTES]>()
                .write(tag.to_ne_bytes());
        }
        if let Ok(bytes) = isize::try_from(layout.size()) {
            self.record_delta(tag, bytes);
        }
        user
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let pad = pad_for(layout);
        let Some(total) = pad.checked_add(layout.size()) else {
            return;
        };
        let Ok(padded) = Layout::from_size_align(total, pad) else {
            return;
        };
        // SAFETY: `ptr` was returned by `TaggedSystemAlloc` with `TAG_BYTES` at `ptr - TAG_BYTES`.
        let tag =
            usize::from_ne_bytes(unsafe { ptr.sub(TAG_BYTES).cast::<[u8; TAG_BYTES]>().read() });
        if let Ok(bytes) = isize::try_from(layout.size()) {
            self.record_delta(tag, -bytes);
        }
        // SAFETY: `ptr.sub(pad)` is the original `System` base pointer for `padded`.
        unsafe { System.dealloc(ptr.sub(pad), padded) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let pad = pad_for(layout);
        let (Some(old_total), Some(new_total)) =
            (pad.checked_add(layout.size()), pad.checked_add(new_size))
        else {
            return core::ptr::null_mut();
        };
        let Ok(padded) = Layout::from_size_align(old_total, pad) else {
            return core::ptr::null_mut();
        };
        // SAFETY: `ptr - TAG_BYTES` holds the original allocation's tag bytes.
        let tag =
            usize::from_ne_bytes(unsafe { ptr.sub(TAG_BYTES).cast::<[u8; TAG_BYTES]>().read() });
        // SAFETY: `ptr.sub(pad)` is the original base pointer and `new_total >= 16`.
        let moved_base = unsafe { System.realloc(ptr.sub(pad), padded, new_total) };
        if moved_base.is_null() {
            return moved_base;
        }
        if let (Ok(old_b), Ok(new_b)) = (isize::try_from(layout.size()), isize::try_from(new_size))
        {
            self.record_delta(tag, new_b - old_b);
        }
        // SAFETY: `moved_base` has `new_total >= pad` bytes, preserving the header bytes.
        unsafe { moved_base.add(pad) }
    }
}

// =============================================================================
// Selective Table-Fault Store Wrapper (Public Mnesis Traits Only)
// =============================================================================

#[derive(Debug, thiserror::Error)]
enum RigStoreError<Cause> {
    #[error("transient refusal with NotApplied provenance")]
    TransientRefused,
    #[error("transient glitch with Store provenance")]
    TransientStoreGlitch,
    #[error("inner backend error")]
    Inner(#[source] Cause),
}

impl<Cause: StoreError> StoreError for RigStoreError<Cause> {
    fn provenance(&self) -> ErrorProvenance {
        match self {
            Self::TransientRefused => ErrorProvenance::NotApplied,
            Self::TransientStoreGlitch => ErrorProvenance::Store,
            Self::Inner(cause) => cause.provenance(),
        }
    }
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum ReleaseFault {
    #[default]
    PassThrough,
    RefuseOnce,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum RosterGate {
    #[default]
    Open,
    Paused,
}

#[derive(Default)]
struct RigControls {
    fail_lease_claim_chunk_index: Option<usize>,
    lease_claim_chunks_seen: usize,
    lease_release_fault: ReleaseFault,
    fail_next_table_scan_with_store_glitch: Option<&'static str>,
    roster_gate: RosterGate,
    point_lock_override: Option<NonZeroUsize>,
}

#[derive(Clone)]
struct RigController {
    controls: Arc<Mutex<RigControls>>,
    roster_released: Arc<Notify>,
}

impl RigController {
    fn new() -> Self {
        Self {
            controls: Arc::new(Mutex::new(RigControls::default())),
            roster_released: Arc::new(Notify::new()),
        }
    }

    fn fail_lease_claim_chunk(&self, chunk_index: usize) {
        self.controls.lock().fail_lease_claim_chunk_index = Some(chunk_index);
    }

    fn fail_next_lease_release(&self) {
        self.controls.lock().lease_release_fault = ReleaseFault::RefuseOnce;
    }

    fn set_point_lock_keys(&self, limit: NonZeroUsize) {
        self.controls.lock().point_lock_override = Some(limit);
    }

    fn fail_next_scan_on(&self, table_substring: &'static str) {
        self.controls.lock().fail_next_table_scan_with_store_glitch = Some(table_substring);
    }

    fn set_roster_gate(&self, gate: RosterGate) {
        self.controls.lock().roster_gate = gate;
        if gate == RosterGate::Open {
            self.roster_released.notify_waiters();
        }
    }
}

struct RigStore<Backend> {
    inner: Store<Backend>,
    controller: RigController,
}

impl<Backend: DurableStoreBackend> RigStore<Backend> {
    fn wrap(inner: Store<Backend>) -> (Store<Self>, RigController) {
        let controller = RigController::new();
        (
            Store::new(Self {
                inner,
                controller: controller.clone(),
            }),
            controller,
        )
    }
}

fn table_contains(table_bytes: &[u8], needle: &str) -> bool {
    table_bytes
        .windows(needle.len())
        .any(|window| window == needle.as_bytes())
}

fn map_rig_table_err<Cause: StoreError>(
    err: TableError<Cause>,
) -> TableError<RigStoreError<Cause>> {
    match err {
        TableError::Rejected(rej) => TableError::Rejected(rej),
        TableError::NotApplied(c) => TableError::NotApplied(RigStoreError::Inner(c)),
        TableError::Store(c) => TableError::Store(RigStoreError::Inner(c)),
        other => panic!("unexpected TableError variant: {other}"),
    }
}

fn map_rig_batches_err<Cause: StoreError>(
    err: TableBatchesError<Cause>,
) -> TableBatchesError<RigStoreError<Cause>> {
    match err {
        TableBatchesError::DuplicateTable { table } => TableBatchesError::DuplicateTable { table },
        TableBatchesError::TableRejected { table, rejection } => {
            TableBatchesError::TableRejected { table, rejection }
        }
        TableBatchesError::NotApplied(c) => TableBatchesError::NotApplied(RigStoreError::Inner(c)),
        TableBatchesError::Store(c) => TableBatchesError::Store(RigStoreError::Inner(c)),
        other => panic!("unexpected TableBatchesError variant: {other}"),
    }
}

fn map_rig_append_err<Cause: StoreError>(
    err: AppendError<Cause>,
) -> AppendError<RigStoreError<Cause>> {
    match err {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::NotApplied(c) => AppendError::NotApplied(RigStoreError::Inner(c)),
        AppendError::Store(c) => AppendError::Store(RigStoreError::Inner(c)),
        other => panic!("unexpected AppendError variant: {other}"),
    }
}

fn map_rig_inbox_err<Cause: StoreError>(
    err: InboxError<Cause>,
) -> InboxError<RigStoreError<Cause>> {
    match err {
        InboxError::NotApplied(c) => InboxError::NotApplied(RigStoreError::Inner(c)),
        InboxError::Store(c) => InboxError::Store(RigStoreError::Inner(c)),
        other => panic!("unexpected InboxError variant: {other}"),
    }
}

impl<Backend: DurableStoreBackend> StateTableStore for RigStore<Backend> {
    type Error = RigStoreError<<Backend as StateTableStore>::Error>;

    async fn get_entry(
        &self,
        table: &impl Id,
        key: &TableKey,
    ) -> Result<Option<TableEntry>, TableError<Self::Error>> {
        if table_contains(table.as_ref(), "__bombay_shard_assigner")
            && key.as_bytes().first() == Some(&2)
        {
            loop {
                let notified = self.controller.roster_released.notified();
                if self.controller.controls.lock().roster_gate == RosterGate::Open {
                    break;
                }
                notified.await;
            }
        }
        self.inner
            .raw()
            .get_entry(table, key)
            .await
            .map_err(map_rig_table_err)
    }

    async fn scan_entries(
        &self,
        table: &impl Id,
        range: &TableRange,
        limit: ScanLimit,
    ) -> Result<TablePage, TableError<Self::Error>> {
        let glitch = {
            let mut guard = self.controller.controls.lock();
            if let Some(needle) = guard.fail_next_table_scan_with_store_glitch
                && table_contains(table.as_ref(), needle)
            {
                guard.fail_next_table_scan_with_store_glitch = None;
                true
            } else {
                false
            }
        };
        if glitch {
            return Err(TableError::Store(RigStoreError::TransientStoreGlitch));
        }
        self.inner
            .raw()
            .scan_entries(table, range, limit)
            .await
            .map_err(map_rig_table_err)
    }

    async fn scan_expired_entries(
        &self,
        table: &impl Id,
        as_of: ExpiryTick,
        after: Option<&ExpiredCursor>,
        limit: ScanLimit,
    ) -> Result<ExpiredPage, TableError<Self::Error>> {
        self.inner
            .raw()
            .scan_expired_entries(table, as_of, after, limit)
            .await
            .map_err(map_rig_table_err)
    }

    async fn commit_table_batch(
        &self,
        table: &impl Id,
        batch: &TableBatch,
    ) -> Result<CommittedBatch, TableError<Self::Error>> {
        let key = StreamKey::from_slice(table.as_ref());
        let scoped = [ScopedTableBatch { table: &key, batch }];
        match self.commit_table_batches(&scoped).await {
            Ok(mut list) => Ok(list.pop().unwrap()),
            Err(TableBatchesError::TableRejected { rejection, .. }) => {
                Err(TableError::Rejected(rejection))
            }
            Err(TableBatchesError::NotApplied(c)) => Err(TableError::NotApplied(c)),
            Err(TableBatchesError::Store(c)) => Err(TableError::Store(c)),
            Err(other) => panic!("unexpected batch error: {other}"),
        }
    }

    async fn commit_table_batches(
        &self,
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<Vec<CommittedBatch>, TableBatchesError<Self::Error>> {
        let refuse = {
            let mut guard = self.controller.controls.lock();
            let mut trigger = false;
            for scoped in tables {
                if table_contains(scoped.table.as_bytes(), "__bombay_shard_leases") {
                    let has_claim =
                        scoped.batch.conditions().iter().any(|cond| {
                            matches!(cond.expected, ExpectedEntry::AbsentOrStoreExpired)
                        });
                    let has_release = scoped
                        .batch
                        .mutations()
                        .iter()
                        .any(|m| matches!(m, TableMutation::Delete { .. }));
                    if has_claim {
                        let idx = guard.lease_claim_chunks_seen;
                        guard.lease_claim_chunks_seen += 1;
                        if guard.fail_lease_claim_chunk_index == Some(idx) {
                            guard.fail_lease_claim_chunk_index = None;
                            trigger = true;
                        }
                    }
                    if has_release && guard.lease_release_fault == ReleaseFault::RefuseOnce {
                        guard.lease_release_fault = ReleaseFault::PassThrough;
                        trigger = true;
                    }
                }
            }
            trigger
        };
        if refuse {
            return Err(TableBatchesError::NotApplied(
                RigStoreError::TransientRefused,
            ));
        }
        self.inner
            .raw()
            .commit_table_batches(tables)
            .await
            .map_err(map_rig_batches_err)
    }

    fn point_lock_keys(&self) -> Option<NonZeroUsize> {
        self.controller
            .controls
            .lock()
            .point_lock_override
            .or_else(|| self.inner.raw().point_lock_keys())
    }
}

impl<Backend: DurableStoreBackend> CheckpointStore<Vec<u8>, Backend::AllPosition>
    for RigStore<Backend>
{
    type Error = RigStoreError<<Backend as StateTableStore>::Error>;

    async fn hydrate_checkpoint(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<CheckpointHydrated<Vec<u8>, Backend::AllPosition>, Self::Error> {
        self.inner
            .raw()
            .hydrate_checkpoint(id, schema_version)
            .await
            .map_err(RigStoreError::Inner)
    }

    async fn commit_checkpoint(
        &self,
        id: &impl Id,
        write: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
    ) -> Result<NonZeroU64, CheckpointError<Self::Error>> {
        self.inner
            .raw()
            .commit_checkpoint(id, write)
            .await
            .map_err(|err| match err {
                CheckpointError::Rejected(r) => CheckpointError::Rejected(r),
                CheckpointError::NotApplied(c) => {
                    CheckpointError::NotApplied(RigStoreError::Inner(c))
                }
                CheckpointError::Store(c) => CheckpointError::Store(RigStoreError::Inner(c)),
                other => panic!("unexpected CheckpointError: {other}"),
            })
    }
}

impl<Backend: DurableStoreBackend> AtomicProjectionStore<Backend::AllPosition>
    for RigStore<Backend>
{
    async fn commit_checkpoint_with_tables(
        &self,
        checkpoint_id: &impl Id,
        checkpoint: CheckpointWrite<'_, Vec<u8>, Backend::AllPosition>,
        tables_to_clear: &[&StreamKey],
        tables: &[ScopedTableBatch<'_>],
    ) -> Result<NonZeroU64, AtomicCheckpointError<<Self as StateTableStore>::Error>> {
        self.inner
            .raw()
            .commit_checkpoint_with_tables(checkpoint_id, checkpoint, tables_to_clear, tables)
            .await
            .map_err(|err| match err {
                AtomicCheckpointError::CheckpointRejected(r) => {
                    AtomicCheckpointError::CheckpointRejected(r)
                }
                AtomicCheckpointError::Tables(t) => {
                    AtomicCheckpointError::Tables(map_rig_batches_err(t))
                }
                other => panic!("unexpected AtomicCheckpointError: {other}"),
            })
    }
}

type RigEventMapper<Backend> =
    fn(<Backend as RawEventStore>::Error) -> RigStoreError<<Backend as RawEventStore>::Error>;

impl<Backend: DurableStoreBackend> RawEventStore for RigStore<Backend> {
    type Error = RigStoreError<<Backend as RawEventStore>::Error>;
    type Stream = MapErr<Backend::Stream, RigEventMapper<Backend>>;
    type AllPosition = Backend::AllPosition;
    type AllStream = MapErr<Backend::AllStream, RigEventMapper<Backend>>;

    async fn append(
        &self,
        id: &StreamKey,
        expected_version: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Self::AllPosition, AppendError<Self::Error>> {
        self.inner
            .raw()
            .append(id, expected_version, batch)
            .await
            .map_err(map_rig_append_err)
    }

    async fn read_stream(
        &self,
        id: &StreamKey,
        from: Version,
    ) -> Result<Self::Stream, Self::Error> {
        let map_fn: RigEventMapper<Backend> = RigStoreError::Inner;
        self.inner
            .raw()
            .read_stream(id, from)
            .await
            .map(|s| s.map_err(map_fn))
            .map_err(RigStoreError::Inner)
    }

    async fn read_all(
        &self,
        from: Option<Self::AllPosition>,
    ) -> Result<Self::AllStream, Self::Error> {
        let map_fn: RigEventMapper<Backend> = RigStoreError::Inner;
        self.inner
            .raw()
            .read_all(from)
            .await
            .map(|s| s.map_err(map_fn))
            .map_err(RigStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> CommandInbox for RigStore<Backend> {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .transfer_authority(stream, expected)
            .await
            .map_err(map_rig_inbox_err)
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Self::AllPosition>, InboxError<Self::Error>> {
        self.inner
            .raw()
            .lookup_command(stream, key)
            .await
            .map_err(map_rig_inbox_err)
    }

    async fn commit_command(
        &self,
        stream: &StreamKey,
        write: CommandWrite<'_>,
    ) -> Result<CommandCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_command(stream, write)
            .await
            .map_err(map_rig_append_err)
    }
}

impl<Backend: DurableStoreBackend> PolicyInbox for RigStore<Backend> {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Self::AllPosition>, InboxError<Self::Error>> {
        self.inner
            .raw()
            .read_policy(stream, key)
            .await
            .map_err(map_rig_inbox_err)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, InboxError<Self::Error>> {
        self.inner
            .raw()
            .compare_policy(stream, expected, value)
            .await
            .map_err(map_rig_inbox_err)
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        expected_policy: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Result<GuardedCommit<Self::AllPosition>, AppendError<Self::Error>> {
        self.inner
            .raw()
            .commit_guarded(stream, expected_policy, write)
            .await
            .map_err(map_rig_append_err)
    }
}

impl<Backend: DurableStoreBackend> SnapshotStore<Vec<u8>, Version> for RigStore<Backend> {
    type Error = RigStoreError<<Backend as SnapshotStore<Vec<u8>, Version>>::Error>;

    async fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> Result<Hydrated<Vec<u8>, Version>, Self::Error> {
        SnapshotStore::<Vec<u8>, Version>::hydrate(self.inner.raw(), id, schema_version)
            .await
            .map_err(RigStoreError::Inner)
    }

    async fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        snapshot: &Vec<u8>,
    ) -> Result<(), Self::Error> {
        SnapshotStore::<Vec<u8>, Version>::commit(
            self.inner.raw(),
            id,
            schema_version,
            position,
            snapshot,
        )
        .await
        .map_err(RigStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> AllWatermarkStore for RigStore<Backend> {
    async fn await_readable_head(
        &self,
    ) -> Result<Option<Self::AllPosition>, <Self as RawEventStore>::Error> {
        self.inner
            .raw()
            .await_readable_head()
            .await
            .map_err(RigStoreError::Inner)
    }
}

impl<Backend: DurableStoreBackend> WakeSource for RigStore<Backend> {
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

// =============================================================================
// Shared Domain Types for Cycle B Oracles, Torture Harnesses & Witnesses
// =============================================================================

const NODE_ALPHA: &str = "EHJvdXRlcmEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_BETA: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_GAMMA: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const MESH_SECRET: u64 = 0xb028_c1cb;

const LEASE_TTL: Duration = Duration::from_secs(9);
const LEASE_GUARD: Duration = Duration::from_secs(1);

fn table_key(bytes: &[u8]) -> TableKey {
    TableKey::try_from_slice(bytes).unwrap()
}

fn protocol_name(raw: &str) -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from(raw)).unwrap()
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct VaultBalance {
    units: i64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialOrd, PartialEq, Serialize)]
struct VaultKey {
    group_id: u16,
    slot: u8,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize, thiserror::Error)]
enum VaultError {
    #[error("insufficient units: have {available}, need {requested}")]
    Insufficient { available: i64, requested: i64 },
}

impl DurableState for VaultBalance {
    const NAME: &'static str = "vault_balances";
    type Id = VaultKey;
    type Error = VaultError;

    fn key(id: &VaultKey) -> TableKey {
        let mut raw = [0_u8; 3];
        raw[..2].copy_from_slice(&id.group_id.to_be_bytes());
        raw[2] = id.slot;
        table_key(&raw)
    }

    fn shard_key(id: &VaultKey) -> Cow<'_, [u8]> {
        Cow::Owned(id.group_id.to_be_bytes().to_vec())
    }
}

/// A `DurableState` whose `Id` is arbitrary non-empty bytes so tests can probe exact
/// `blake3 + jumphash` shard placement via public `TransactionError::CrossShardUnsupported`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct RawKeyProbeState(u8);

impl DurableState for RawKeyProbeState {
    const NAME: &'static str = "raw_key_probe";
    type Id = Vec<u8>;
    type Error = Infallible;

    fn key(id: &Vec<u8>) -> TableKey {
        if id.is_empty() {
            table_key(&[0])
        } else {
            table_key(&id[..id.len().min(64)])
        }
    }

    fn shard_key(id: &Vec<u8>) -> Cow<'_, [u8]> {
        Cow::Borrowed(id.as_slice())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct AddUnits(i64);

impl StateCommand<VaultBalance> for AddUnits {
    type Reply = i64;

    fn decide(
        self,
        stored: Option<&VaultBalance>,
    ) -> Result<StateEffect<VaultBalance, i64>, VaultError> {
        let current = stored.map_or(0, |v| v.units);
        let next = current + self.0;
        if next < 0 {
            return Err(VaultError::Insufficient {
                available: current,
                requested: -self.0,
            });
        }
        Ok(StateEffect::persist(VaultBalance { units: next }, next))
    }
}

impl RoutedStateCommand<VaultBalance> for AddUnits {
    const WIRE_NAME: &'static str = "add_units";
}

struct InspectUnits;

impl StateCommand<VaultBalance> for InspectUnits {
    type Reply = Option<i64>;

    fn decide(
        self,
        stored: Option<&VaultBalance>,
    ) -> Result<StateEffect<VaultBalance, Option<i64>>, VaultError> {
        Ok(StateEffect::keep(stored.map(|v| v.units)))
    }
}

struct EraseVault;

impl StateCommand<VaultBalance> for EraseVault {
    type Reply = bool;

    fn decide(
        self,
        stored: Option<&VaultBalance>,
    ) -> Result<StateEffect<VaultBalance, bool>, VaultError> {
        Ok(StateEffect::delete(stored.is_some()))
    }
}

struct AuxTable;

impl StateTableSchema for AuxTable {
    const NAME: &'static str = "aux_ledger";
}

struct TxNoticeQueue;

impl JobQueueSchema for TxNoticeQueue {
    const NAME: &'static str = "tx_notices";
    type Payload = u64;
}

struct SilentNoticeWorker;

impl JobWorker<TxNoticeQueue> for SilentNoticeWorker {
    type Error = Infallible;

    fn run(
        &self,
        _attempt: JobAttempt<u64>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> {
        ready(Ok(JobOutcome::Done))
    }
}

#[derive(Debug, thiserror::Error)]
enum UserTxAbort {
    #[error("deliberate user closure abort")]
    Aborted,
    #[error("negative balance rejected")]
    Negative,
    #[error(transparent)]
    Workspace(#[from] WorkspaceError),
}

// Event-sourced aggregate for ClusterSharded + Attack A + Oracle 2
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
enum CounterDelta {
    Added(i64),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct CounterTotal(i64);

impl AggregateState for CounterTotal {
    type Event = CounterDelta;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, event: &CounterDelta) -> Self {
        match event {
            CounterDelta::Added(delta) => Self(self.0 + delta),
        }
    }
}

#[mnesis::aggregate(state = CounterTotal, error = VaultError, id = String)]
struct ShardedCounter;

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
struct ApplyDelta(i64);

impl Handle<ApplyDelta> for ShardedCounter {
    fn handle(
        current: &CounterTotal,
        ApplyDelta(delta): ApplyDelta,
    ) -> Result<Option<Events<CounterDelta>>, VaultError> {
        let next = current.0 + delta;
        if next < 0 {
            return Err(VaultError::Insufficient {
                available: current.0,
                requested: -delta,
            });
        }
        Ok(Some(Events::new(CounterDelta::Added(delta))))
    }
}

impl RoutedCommand<ShardedCounter> for ApplyDelta {
    const WIRE_NAME: &'static str = "apply_delta";
}

fn mesh_identity(aid_str: &str, network: Network) -> SimulatedMeshIdentity {
    let deployment = DeploymentId::try_from(Box::<str>::from("red-cycle-b")).unwrap();
    let aid: NodeAid = aid_str.parse().unwrap();
    SimulatedMeshIdentity::new(aid, deployment, network, MESH_SECRET)
}

fn standard_shard_lease() -> ShardLeaseConfig {
    ShardLeaseConfig::standard()
        .lease(LEASE_TTL, LEASE_GUARD)
        .unwrap()
}

struct ClusterPeer {
    app: RunningApp,
    vaults: StateEntities<VaultBalance>,
    counters: Entities<ShardedCounter>,
}

async fn boot_cluster_peer<Backend: DurableStoreBackend>(
    store: StoreConfig<Backend>,
    identity: Option<SimulatedMeshIdentity>,
    lease: ShardLeaseConfig,
) -> ClusterPeer {
    if let Some(id) = identity {
        let mut open = App::begin()
            .store(store)
            .test_identity(id)
            .open()
            .await
            .unwrap();
        let vaults = open
            .durable_state(
                DurableStateHosting::<VaultBalance>::new()
                    .cluster_sharded(lease.clone())
                    .routes::<AddUnits>(),
            )
            .await
            .unwrap();
        let counters = open
            .entity(
                ShardedCounter
                    .hosting()
                    .cluster_sharded(lease)
                    .route::<ApplyDelta, _>(),
            )
            .await
            .unwrap();
        ClusterPeer {
            app: open.ready().await.unwrap(),
            vaults,
            counters,
        }
    } else {
        let mut open = App::begin().store(store).open().await.unwrap();
        let vaults = open
            .durable_state(
                DurableStateHosting::<VaultBalance>::new()
                    .cluster_sharded(lease.clone())
                    .routes::<AddUnits>(),
            )
            .await
            .unwrap();
        let counters = open
            .entity(
                ShardedCounter
                    .hosting()
                    .cluster_sharded(lease)
                    .route::<ApplyDelta, _>(),
            )
            .await
            .unwrap();
        ClusterPeer {
            app: open.ready().await.unwrap(),
            vaults,
            counters,
        }
    }
}

// =============================================================================
// SECTION 1A: Zero-Shared-Code Reference Model — Oracle 1 (Actor PACT Transactions)
// =============================================================================

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TableMutationKind {
    AddDelta(i64),
    DeleteRow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RaceInjection {
    Clean,
    LoseOnceNoRetry,
    LoseOnceWithRetry,
}

#[derive(Clone, Copy, Debug)]
struct TableTxSpec {
    read_slot: u8,
    write_slot: u8,
    mutation: TableMutationKind,
    race: RaceInjection,
}

#[derive(Clone, Debug)]
enum PactTraceStep {
    EntityTx {
        declarations: Vec<(u8, bool)>,
        deltas: [i64; 4],
        delete_mask: u8,
        abort_after_staging: bool,
    },
    TableTx(TableTxSpec),
    DirectEntity {
        slot: u8,
        delta: i64,
        erase: bool,
    },
}

fn pact_step_strategy() -> impl Strategy<Value = PactTraceStep> {
    let table_mut = prop_oneof![
        4 => (1_i64..50).prop_map(TableMutationKind::AddDelta),
        1 => Just(TableMutationKind::DeleteRow),
    ];
    let race_kind = prop_oneof![
        6 => Just(RaceInjection::Clean),
        1 => Just(RaceInjection::LoseOnceNoRetry),
        1 => Just(RaceInjection::LoseOnceWithRetry),
    ];
    prop_oneof![
        4 => (
            prop::collection::vec((0_u8..4, any::<bool>()), 1..=6),
            [-25_i64..40, -25..40, -25..40, -25..40],
            0_u8..16,
            prop::bool::weighted(0.2),
        )
            .prop_map(|(declarations, deltas, delete_mask, abort_after_staging)| {
                PactTraceStep::EntityTx {
                    declarations,
                    deltas,
                    delete_mask,
                    abort_after_staging,
                }
            }),
        2 => (0_u8..4, 0_u8..4, table_mut, race_kind).prop_map(
            |(read_slot, write_slot, mutation, race)| {
                PactTraceStep::TableTx(TableTxSpec {
                    read_slot,
                    write_slot,
                    mutation,
                    race,
                })
            },
        ),
        2 => (0_u8..4, -20_i64..50, prop::bool::weighted(0.15)).prop_map(
            |(slot, delta, erase)| PactTraceStep::DirectEntity { slot, delta, erase }
        ),
    ]
}

#[derive(Default)]
struct DumbPactOracle {
    entities: BTreeMap<u8, i64>,
    tables: BTreeMap<u8, i64>,
}

impl DumbPactOracle {
    fn apply_entity_tx(
        &mut self,
        declarations: &[(u8, bool)],
        deltas: &[i64; 4],
        delete_mask: u8,
        abort_after_staging: bool,
    ) -> Result<i64, ()> {
        let mut access: BTreeMap<u8, bool> = BTreeMap::new();
        for &(slot, writable) in declarations {
            let entry = access.entry(slot).or_insert(false);
            *entry = *entry || writable;
        }
        let mut staged = self.entities.clone();
        let mut sum = 0_i64;
        for (&slot, &writable) in &access {
            let current = staged.get(&slot).copied().unwrap_or(0);
            sum += current;
            if writable {
                if (delete_mask & (1 << slot)) != 0 {
                    staged.remove(&slot);
                } else {
                    let next = current + deltas[usize::from(slot)];
                    if next < 0 {
                        return Err(());
                    }
                    staged.insert(slot, next);
                }
            }
        }
        if abort_after_staging {
            return Err(());
        }
        self.entities = staged;
        Ok(sum)
    }

    fn apply_table_tx(&mut self, spec: TableTxSpec) -> Result<(), ()> {
        if spec.race == RaceInjection::LoseOnceNoRetry {
            return Err(());
        }
        let base = self.tables.get(&spec.read_slot).copied().unwrap_or(0);
        match spec.mutation {
            TableMutationKind::DeleteRow => {
                self.tables.remove(&spec.write_slot);
            }
            TableMutationKind::AddDelta(delta) => {
                let prev = self.tables.get(&spec.write_slot).copied().unwrap_or(0);
                self.tables.insert(spec.write_slot, prev + base + delta);
            }
        }
        Ok(())
    }

    fn apply_direct(&mut self, slot: u8, delta: i64, erase: bool) {
        if erase {
            self.entities.remove(&slot);
        } else {
            let current = self.entities.get(&slot).copied().unwrap_or(0);
            let next = current + delta;
            if next >= 0 {
                self.entities.insert(slot, next);
            }
        }
    }
}

fn encode_i64(val: i64) -> Bytes {
    Bytes::copy_from_slice(&val.to_be_bytes())
}

fn decode_i64(bytes: &[u8]) -> i64 {
    i64::from_be_bytes(bytes.try_into().unwrap())
}

async fn run_pact_entity_step(
    running: &RunningApp,
    vaults: &StateEntities<VaultBalance>,
    oracle: &mut DumbPactOracle,
    declarations: Vec<(u8, bool)>,
    deltas: [i64; 4],
    delete_mask: u8,
    abort_after_staging: bool,
) {
    let expected = oracle.apply_entity_tx(&declarations, &deltas, delete_mask, abort_after_staging);
    let mut tx = running.transaction();
    let mut effective: BTreeMap<u8, bool> = BTreeMap::new();
    for &(slot, writable) in &declarations {
        let key = VaultKey { group_id: 1, slot };
        tx = if writable {
            tx.write(vaults, &key)
        } else {
            tx.read(vaults, &key)
        };
        let entry = effective.entry(slot).or_insert(false);
        *entry = *entry || writable;
    }
    let actual = tx
        .run(|ws| -> Result<i64, UserTxAbort> {
            let mut sum = 0_i64;
            for (&slot, &writable) in &effective {
                let key = VaultKey { group_id: 1, slot };
                let current = ws.get(vaults, &key)?.map_or(0, |v| v.units);
                sum += current;
                if writable {
                    if (delete_mask & (1 << slot)) != 0 {
                        ws.delete(vaults, &key)?;
                    } else {
                        let next = current + deltas[usize::from(slot)];
                        if next < 0 {
                            return Err(UserTxAbort::Negative);
                        }
                        ws.put(vaults, &key, &VaultBalance { units: next })?;
                    }
                }
            }
            if abort_after_staging {
                return Err(UserTxAbort::Aborted);
            }
            Ok(sum)
        })
        .await;
    match expected {
        Ok(exp_sum) => assert_eq!(actual.unwrap(), exp_sum),
        Err(()) => assert!(actual.is_err()),
    }
}

async fn run_pact_table_step(
    running: &RunningApp,
    aux: &StateTable<AuxTable>,
    script: &scripted_store::StoreScript,
    oracle: &mut DumbPactOracle,
    spec: TableTxSpec,
) {
    let rkey = table_key(&[spec.read_slot]);
    let wkey = table_key(&[spec.write_slot]);
    let inject_race = spec.race != RaceInjection::Clean;
    if inject_race && !oracle.tables.contains_key(&spec.read_slot) {
        let mut seed_batch = TableBatch::builder();
        seed_batch.put(rkey.clone(), encode_i64(0), None);
        aux.commit(seed_batch.build().unwrap()).await.unwrap();
        oracle.tables.insert(spec.read_slot, 0);
    }
    if inject_race {
        script.fault_writes([WriteFault::LoseRace]);
    }
    let expected = oracle.apply_table_tx(spec);
    let retries = if spec.race == RaceInjection::LoseOnceWithRetry {
        2
    } else {
        0
    };
    let actual = running
        .table_transaction()
        .read(aux, &rkey)
        .write(aux, &wkey)
        .max_retries(retries)
        .run(|ws| -> Result<(), UserTxAbort> {
            let base = ws.get(aux, &rkey)?.map_or(0, |r| decode_i64(r.value));
            match spec.mutation {
                TableMutationKind::DeleteRow => ws.delete(aux, &wkey)?,
                TableMutationKind::AddDelta(delta) => {
                    let prev = ws.get(aux, &wkey)?.map_or(0, |r| decode_i64(r.value));
                    let encoded = encode_i64(prev + base + delta);
                    ws.put(
                        aux,
                        &wkey,
                        TableRow {
                            value: &encoded,
                            expires_at: None,
                        },
                    )?;
                }
            }
            Ok(())
        })
        .await;
    match expected {
        Ok(()) => assert!(actual.is_ok(), "{actual:?}"),
        Err(()) => assert!(
            matches!(actual, Err(TransactionError::Conflict { .. })),
            "{actual:?}"
        ),
    }
}

async fn assert_pact_step_oracle(
    vaults: &StateEntities<VaultBalance>,
    aux: &StateTable<AuxTable>,
    oracle: &DumbPactOracle,
) {
    for slot in 0_u8..4 {
        let key = VaultKey { group_id: 1, slot };
        let expected_val = oracle.entities.get(&slot).copied();
        let ram_val = vaults
            .get(key)
            .read_linearizable()
            .await
            .unwrap()
            .map(|v| v.units);
        let ask_val = vaults.get(key).ask(InspectUnits).await.unwrap();
        let disk_val = vaults.get(key).read().await.unwrap().map(|v| v.units);
        assert_eq!(
            ram_val, expected_val,
            "stale linearizable RAM at slot {slot}"
        );
        assert_eq!(ask_val, expected_val, "stale actor ask RAM at slot {slot}");
        assert_eq!(disk_val, expected_val, "disk mismatch at slot {slot}");

        let tkey = table_key(&[slot]);
        let expected_tbl = oracle.tables.get(&slot).copied();
        let actual_tbl = aux
            .get(&tkey)
            .await
            .unwrap()
            .map(|entry| decode_i64(&entry.value));
        assert_eq!(actual_tbl, expected_tbl, "table mismatch at slot {slot}");
    }
}

#[test]
fn proptest_oracle_1_actor_pact_transactions_match_btreemap_reference() {
    let mut runner = TestRunner::new(ProptestRunnerConfig::with_cases(256));
    let strategy = prop::collection::vec(pact_step_strategy(), 40);
    runner
        .run(&strategy, |trace| {
            run_test(async {
                let (scripted, script) = ScriptedStore::over(Store::new(InMemoryStore::new()));
                let mut open = App::begin().store(scripted).open().await.unwrap();
                let vaults = open
                    .durable_state(DurableStateHosting::<VaultBalance>::new())
                    .await
                    .unwrap();
                let aux = open
                    .state_table(StateTableHosting::<AuxTable>::new())
                    .await
                    .unwrap();
                let running = open.ready().await.unwrap();
                let mut oracle = DumbPactOracle::default();

                for step in trace {
                    match step {
                        PactTraceStep::EntityTx {
                            declarations,
                            deltas,
                            delete_mask,
                            abort_after_staging,
                        } => {
                            run_pact_entity_step(
                                &running,
                                &vaults,
                                &mut oracle,
                                declarations,
                                deltas,
                                delete_mask,
                                abort_after_staging,
                            )
                            .await;
                        }
                        PactTraceStep::TableTx(spec) => {
                            run_pact_table_step(&running, &aux, &script, &mut oracle, spec).await;
                        }
                        PactTraceStep::DirectEntity { slot, delta, erase } => {
                            oracle.apply_direct(slot, delta, erase);
                            let key = VaultKey { group_id: 1, slot };
                            if erase {
                                let _erased = vaults.get(key).ask(EraseVault).await.unwrap();
                            } else {
                                let _res = vaults.get(key).ask(AddUnits(delta)).await;
                            }
                        }
                    }
                    assert_pact_step_oracle(&vaults, &aux, &oracle).await;
                }
                let _report = retired_clean(running).await;
            });
            Ok(())
        })
        .unwrap();
}

// =============================================================================
// SECTION 1B: Zero-Shared-Code Reference Model — Oracle 2 (`ClusterSharded` Placement & Routing)
// =============================================================================

fn independent_reference_shard(key: &[u8], total_shards: u16) -> u16 {
    let mut hasher = blake3::Hasher::new_derive_key("bombay.placement.shard.v1");
    hasher.update(key);
    let mut digest = [0_u8; 8];
    hasher.finalize_xof().fill(&mut digest);
    let slot =
        JumpHasher::new_with_keys(0, 0).slot(&u64::from_le_bytes(digest), u32::from(total_shards));
    u16::try_from(slot).unwrap()
}

#[derive(Clone, Debug)]
enum ClusterRoutedOp {
    StateWrite {
        peer_idx: usize,
        slot: u8,
        delta: i64,
    },
    StateRead {
        peer_idx: usize,
        slot: u8,
    },
    AggregateWrite {
        peer_idx: usize,
        slot: u8,
        delta: i64,
    },
    AggregateRead {
        peer_idx: usize,
        slot: u8,
    },
}

fn cluster_routed_op_strategy() -> impl Strategy<Value = ClusterRoutedOp> {
    prop_oneof![
        (0_usize..3, 0_u8..6, -20_i64..45).prop_map(|(peer_idx, slot, delta)| {
            ClusterRoutedOp::StateWrite {
                peer_idx,
                slot,
                delta,
            }
        }),
        (0_usize..3, 0_u8..6)
            .prop_map(|(peer_idx, slot)| ClusterRoutedOp::StateRead { peer_idx, slot }),
        (0_usize..3, 0_u8..6, -20_i64..45).prop_map(|(peer_idx, slot, delta)| {
            ClusterRoutedOp::AggregateWrite {
                peer_idx,
                slot,
                delta,
            }
        }),
        (0_usize..3, 0_u8..6)
            .prop_map(|(peer_idx, slot)| ClusterRoutedOp::AggregateRead { peer_idx, slot }),
    ]
}

async fn probe_group_settled(peers: &[ClusterPeer], gid: u16, owned_by_peer: &mut [usize]) -> bool {
    let key = VaultKey {
        group_id: gid,
        slot: 0,
    };
    let mut owner_idx = None;
    let mut non_owners_pointing = 0_usize;
    for (idx, peer) in peers.iter().enumerate() {
        match peer.vaults.get(key).read_linearizable().await {
            Ok(_) => {
                if owner_idx.replace(idx).is_some() {
                    return false;
                }
            }
            Err(DurableStateError::Shard(ShardRefusal::NotOwned {
                owner: Some(owner), ..
            })) if owner.endpoint().is_some() => {
                non_owners_pointing += 1;
            }
            Err(_) => return false,
        }
    }
    let Some(idx) = owner_idx else {
        return false;
    };
    if non_owners_pointing != peers.len() - 1 {
        return false;
    }
    owned_by_peer[idx] += 1;
    true
}

async fn wait_cluster_settled(peers: &[ClusterPeer], probe_groups: &[u16]) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut owned_by_peer = vec![0_usize; peers.len()];
        let mut all_assigned = true;
        for &gid in probe_groups {
            if !probe_group_settled(peers, gid, &mut owned_by_peer).await {
                all_assigned = false;
                break;
            }
        }
        if all_assigned && owned_by_peer.iter().all(|&count| count > 0) {
            return;
        }
        assert!(Instant::now() < deadline, "cluster shards did not settle");
        sleep(Duration::from_millis(20)).await;
    }
}

async fn execute_routed_state_write(
    peer: &ClusterPeer,
    case_tag: u16,
    slot: u8,
    delta: i64,
    state_oracle: &mut BTreeMap<u8, i64>,
) {
    let vkey = VaultKey {
        group_id: case_tag.wrapping_add(u16::from(slot)),
        slot,
    };
    let next = state_oracle.get(&slot).copied().unwrap_or(0) + delta;
    let res = peer.vaults.get(vkey).ask_routed(AddUnits(delta)).await;
    if next < 0 {
        assert!(matches!(res, Err(DurableStateError::Rejected(_))));
    } else {
        assert_eq!(res.unwrap(), next);
        state_oracle.insert(slot, next);
    }
}

async fn execute_routed_aggregate_write(
    peer: &ClusterPeer,
    case_tag: u16,
    slot: u8,
    delta: i64,
    agg_oracle: &mut BTreeMap<u8, i64>,
) {
    let agg_key = format!("case-{case_tag}-slot-{slot}");
    let next = agg_oracle.get(&slot).copied().unwrap_or(0) + delta;
    let res = peer
        .counters
        .get(agg_key)
        .handle_routed(ApplyDelta(delta))
        .await
        .unwrap();
    if next < 0 {
        assert!(matches!(res, Decision::Rejected(_)));
    } else {
        assert_eq!(res, Decision::Changed(CounterTotal(next)));
        agg_oracle.insert(slot, next);
    }
}

async fn execute_single_routed_op(
    peers: &[ClusterPeer],
    case_tag: u16,
    state_oracle: &mut BTreeMap<u8, i64>,
    agg_oracle: &mut BTreeMap<u8, i64>,
    op: ClusterRoutedOp,
) {
    let active_len = peers.len();
    match op {
        ClusterRoutedOp::StateWrite {
            peer_idx,
            slot,
            delta,
        } => {
            execute_routed_state_write(
                &peers[peer_idx % active_len],
                case_tag,
                slot,
                delta,
                state_oracle,
            )
            .await;
        }
        ClusterRoutedOp::StateRead { peer_idx, slot } => {
            let peer = &peers[peer_idx % active_len];
            let vkey = VaultKey {
                group_id: case_tag.wrapping_add(u16::from(slot)),
                slot,
            };
            let expected = state_oracle
                .get(&slot)
                .copied()
                .map(|units| VaultBalance { units });
            let actual = peer
                .vaults
                .get(vkey)
                .read_linearizable_routed()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        }
        ClusterRoutedOp::AggregateWrite {
            peer_idx,
            slot,
            delta,
        } => {
            execute_routed_aggregate_write(
                &peers[peer_idx % active_len],
                case_tag,
                slot,
                delta,
                agg_oracle,
            )
            .await;
        }
        ClusterRoutedOp::AggregateRead { peer_idx, slot } => {
            let peer = &peers[peer_idx % active_len];
            let agg_key = format!("case-{case_tag}-slot-{slot}");
            let expected = CounterTotal(agg_oracle.get(&slot).copied().unwrap_or(0));
            let actual = peer.counters.get(agg_key).state_routed().await.unwrap();
            assert_eq!(actual, expected);
        }
    }
}

async fn execute_routed_case(peers: &[ClusterPeer], case_tag: u16, ops: Vec<ClusterRoutedOp>) {
    let mut state_oracle: BTreeMap<u8, i64> = BTreeMap::new();
    let mut agg_oracle: BTreeMap<u8, i64> = BTreeMap::new();
    for op in ops {
        execute_single_routed_op(peers, case_tag, &mut state_oracle, &mut agg_oracle, op).await;
    }
}

async fn assert_non_owner_shard_ids(peers: &[ClusterPeer]) {
    for gid in 0_u16..12 {
        let vkey = VaultKey {
            group_id: gid,
            slot: 0,
        };
        let expected_shard = independent_reference_shard(&gid.to_be_bytes(), 6);
        for peer in peers {
            if let Err(DurableStateError::Shard(ShardRefusal::NotOwned { shard, .. })) =
                peer.vaults.get(vkey).read_linearizable().await
            {
                assert_eq!(shard.get(), expected_shard);
            }
        }
    }
}

async fn run_cluster_routed_campaign() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let raw_store = InMemoryStore::new().with_clock(ticks).into_store();
    let make_cfg =
        || StoreConfig::new(raw_store.clone()).shards(ShardCount::new(NonZeroU16::new(6).unwrap()));

    let p1 = boot_cluster_peer(
        make_cfg(),
        Some(mesh_identity(
            NODE_ALPHA,
            Network::router(ConnectionEndpoints::new(vec!["127.0.0.1:0".to_owned()])),
        )),
        standard_shard_lease(),
    )
    .await;
    let [addr] = p1.app.bound_locators().try_into().unwrap();
    let p2 = boot_cluster_peer(
        make_cfg(),
        Some(mesh_identity(
            NODE_BETA,
            Network::client(ConnectionEndpoints::new(vec![addr.clone()])),
        )),
        standard_shard_lease(),
    )
    .await;
    let p3 = boot_cluster_peer(
        make_cfg(),
        Some(mesh_identity(
            NODE_GAMMA,
            Network::client(ConnectionEndpoints::new(vec![addr.clone()])),
        )),
        standard_shard_lease(),
    )
    .await;
    let mut peers = vec![p1, p2, p3];
    let groups: Vec<u16> = (0..32).collect();
    wait_cluster_settled(&peers, &groups).await;
    assert_non_owner_shard_ids(&peers).await;

    let mut live_runner = TestRunner::new(ProptestRunnerConfig::with_cases(256));
    let trace_strategy = prop::collection::vec(cluster_routed_op_strategy(), 12);
    let collected_traces = Mutex::new(Vec::with_capacity(256));
    live_runner
        .run(&trace_strategy, |ops| {
            collected_traces.lock().push(ops);
            Ok(())
        })
        .unwrap();

    for (case_idx, ops) in collected_traces.into_inner().into_iter().enumerate() {
        let case_tag = u16::try_from((case_idx + 1) * 16).unwrap();
        execute_routed_case(&peers, case_tag, ops).await;

        if case_idx == 128 {
            let retiring = peers.pop().unwrap();
            retiring.app.shutdown().await.unwrap();
            clock.advance_ms(2_000);
            wait_cluster_settled(&peers, &groups).await;
            let rejoined = boot_cluster_peer(
                make_cfg(),
                Some(mesh_identity(
                    NODE_GAMMA,
                    Network::client(ConnectionEndpoints::new(vec![addr.clone()])),
                )),
                standard_shard_lease(),
            )
            .await;
            peers.push(rejoined);
            wait_cluster_settled(&peers, &groups).await;
        }
    }

    for peer in peers.into_iter().rev() {
        peer.app.shutdown().await.unwrap();
    }
}

#[test]
fn proptest_oracle_2_cluster_sharded_placement_and_routing_match_btreemap_reference() {
    // Part A: 256 cases verifying Bombay's public `blake3 + jumphash` shard placement
    // via `TransactionError::CrossShardUnsupported` against our zero-shared-code reference!
    let mut hash_runner = TestRunner::new(ProptestRunnerConfig::with_cases(256));
    let hash_strategy = (
        2_u16..=512,
        prop::collection::vec(any::<u8>(), 1..48),
        prop::collection::vec(any::<u8>(), 1..48),
    );
    hash_runner
        .run(&hash_strategy, |(num_shards, key_a, key_b)| {
            run_test(async {
                let count = ShardCount::new(NonZeroU16::new(num_shards).unwrap());
                let store = StoreConfig::new(Store::new(InMemoryStore::new())).shards(count);
                let mut open = App::begin().store(store).open().await.unwrap();
                let probes = open
                    .durable_state(DurableStateHosting::<RawKeyProbeState>::new())
                    .await
                    .unwrap();
                let running = open.ready().await.unwrap();

                let exp_a = independent_reference_shard(&key_a, num_shards);
                let exp_b = independent_reference_shard(&key_b, num_shards);
                let res = running
                    .transaction()
                    .read(&probes, &key_a)
                    .read(&probes, &key_b)
                    .run(|_ws| Ok::<_, WorkspaceError>(()))
                    .await;
                if exp_a == exp_b {
                    assert!(res.is_ok(), "same shard {exp_a} should pass: {res:?}");
                } else {
                    let Err(TransactionError::CrossShardUnsupported { first, second }) = res else {
                        panic!("distinct shards {exp_a} vs {exp_b} must fail: {res:?}");
                    };
                    assert_eq!((first.get(), second.get()), (exp_a, exp_b));
                }
                let _report = retired_clean(running).await;
            });
            Ok(())
        })
        .unwrap();

    // Part B: 256 randomized end-to-end routed traces over a live 3-node TLS 1.3 Zenoh
    // ClusterSharded cluster against our zero-shared-code BTreeMap DumbOracle!
    run_test_with(
        RuntimeConfig::worker_threads(NonZeroUsize::new(4).unwrap()),
        run_cluster_routed_campaign(),
    );
}

// =============================================================================
// SECTION 2: `StepwiseCancelRunner` / Future-Drop Torture (`L6`)
// =============================================================================

#[bombay::test(worker_threads = 2)]
async fn cancel_torture_running_transaction_at_every_pending_poll() {
    let mut open = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let vaults = open
        .durable_state(DurableStateHosting::<VaultBalance>::new())
        .await
        .unwrap();
    let timings = JobTimings::standard(Duration::from_secs(30)).unwrap();
    let queue = open
        .job_queue(JobQueueHosting::<TxNoticeQueue, _>::new(
            SilentNoticeWorker,
            timings,
        ))
        .await
        .unwrap();
    let running = Arc::new(open.ready().await.unwrap());

    let k1 = VaultKey {
        group_id: 9,
        slot: 1,
    };
    let k2 = VaultKey {
        group_id: 9,
        slot: 2,
    };
    let k3 = VaultKey {
        group_id: 9,
        slot: 3,
    };
    for key in [k1, k2, k3] {
        assert_eq!(vaults.get(key).ask(AddUnits(1_000)).await.unwrap(), 1_000);
    }

    let handle = TokioHandle::current();
    let drops = Arc::new(AtomicUsize::new(0));
    let (running_cl, vaults_cl, queue_cl, drops_cl) = (
        Arc::clone(&running),
        vaults.clone(),
        queue.clone(),
        Arc::clone(&drops),
    );

    spawn_blocking(move || {
        let _guard = handle.enter();
        let outcome = assert_cancellation_safe(
            64,
            || {
                running_cl
                    .transaction()
                    .write(&vaults_cl, &k1)
                    .write(&vaults_cl, &k2)
                    .read(&vaults_cl, &k3)
                    .with_job_queue(&queue_cl)
                    .run(|ws| -> Result<(), UserTxAbort> {
                        let a = ws.get(&vaults_cl, &k1)?.map_or(0, |v| v.units);
                        let b = ws.get(&vaults_cl, &k2)?.map_or(0, |v| v.units);
                        let _c = ws.get(&vaults_cl, &k3)?;
                        ws.put(&vaults_cl, &k1, &VaultBalance { units: a - 5 })?;
                        ws.put(&vaults_cl, &k2, &VaultBalance { units: b + 5 })?;
                        ws.enqueue(&queue_cl, JobChange::Enqueue(JobDraft::new(5)))?;
                        Ok(())
                    })
            },
            |_step| thread::sleep(Duration::from_millis(2)),
            |_cancelled_at| {
                drops_cl.fetch_add(1, Ordering::AcqRel);
                handle.block_on(within(async {
                    let v1 = vaults_cl.get(k1).ask(InspectUnits).await.unwrap().unwrap();
                    let v2 = vaults_cl.get(k2).ask(InspectUnits).await.unwrap().unwrap();
                    let v3 = vaults_cl
                        .get(k3)
                        .read_linearizable()
                        .await
                        .unwrap()
                        .unwrap()
                        .units;
                    assert_eq!(v1 + v2 + v3, 3_000, "conservation broken after cancel");
                }));
            },
        );
        outcome.unwrap();
    })
    .await
    .unwrap();

    assert!(drops.load(Ordering::Acquire) > 1);
    let running = Arc::try_unwrap(running).unwrap();
    let _report = retired_clean(running).await;
}

#[bombay::test(worker_threads = 2)]
async fn cancel_torture_table_transaction_at_every_pending_poll() {
    let mut open = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let aux = open
        .state_table(StateTableHosting::<AuxTable>::new())
        .await
        .unwrap();
    let timings = JobTimings::standard(Duration::from_secs(30)).unwrap();
    let queue = open
        .job_queue(JobQueueHosting::<TxNoticeQueue, _>::new(
            SilentNoticeWorker,
            timings,
        ))
        .await
        .unwrap();
    let running = Arc::new(open.ready().await.unwrap());

    let k1 = table_key(b"k1");
    let k2 = table_key(b"k2");
    let mut init_batch = TableBatch::builder();
    init_batch.put(k1.clone(), encode_i64(500), None);
    init_batch.put(k2.clone(), encode_i64(500), None);
    aux.commit(init_batch.build().unwrap()).await.unwrap();

    let handle = TokioHandle::current();
    let (running_cl, aux_cl, queue_cl) = (Arc::clone(&running), aux.clone(), queue.clone());
    spawn_blocking(move || {
        let _guard = handle.enter();
        let outcome = assert_cancellation_safe(
            64,
            || {
                let r1 = k1.clone();
                let r2 = k2.clone();
                let tbl = aux_cl.clone();
                let q = queue_cl.clone();
                let app = Arc::clone(&running_cl);
                async move {
                    app.table_transaction()
                        .write(&tbl, &r1)
                        .write(&tbl, &r2)
                        .with_job_queue(&q)
                        .run(|ws| -> Result<(), UserTxAbort> {
                            let a = ws.get(&tbl, &r1)?.map_or(0, |r| decode_i64(r.value));
                            let b = ws.get(&tbl, &r2)?.map_or(0, |r| decode_i64(r.value));
                            let enc_a = encode_i64(a - 1);
                            let enc_b = encode_i64(b + 1);
                            ws.put(
                                &tbl,
                                &r1,
                                TableRow {
                                    value: &enc_a,
                                    expires_at: None,
                                },
                            )?;
                            ws.put(
                                &tbl,
                                &r2,
                                TableRow {
                                    value: &enc_b,
                                    expires_at: None,
                                },
                            )?;
                            ws.enqueue(&q, JobChange::Enqueue(JobDraft::new(1)))?;
                            Ok(())
                        })
                        .await
                }
            },
            |_step| thread::sleep(Duration::from_millis(2)),
            |_cancelled_at| {
                handle.block_on(within(async {
                    let a = decode_i64(&aux_cl.get(&k1).await.unwrap().unwrap().value);
                    let b = decode_i64(&aux_cl.get(&k2).await.unwrap().unwrap().value);
                    assert_eq!(a + b, 1_000, "table conservation broken after drop");
                }));
            },
        );
        outcome.unwrap();
    })
    .await
    .unwrap();

    let running = Arc::try_unwrap(running).unwrap();
    let _report = retired_clean(running).await;
}

#[bombay::test(worker_threads = 4)]
async fn cancel_torture_routed_ask_and_handle_at_every_pending_poll() {
    let raw_store = Store::new(InMemoryStore::new());
    let make_cfg =
        || StoreConfig::new(raw_store.clone()).shards(ShardCount::new(NonZeroU16::new(2).unwrap()));
    let p1 = boot_cluster_peer(
        make_cfg(),
        Some(mesh_identity(
            NODE_ALPHA,
            Network::router(ConnectionEndpoints::new(vec!["127.0.0.1:0".to_owned()])),
        )),
        standard_shard_lease(),
    )
    .await;
    let [addr] = p1.app.bound_locators().try_into().unwrap();
    let p2 = boot_cluster_peer(
        make_cfg(),
        Some(mesh_identity(
            NODE_BETA,
            Network::client(ConnectionEndpoints::new(vec![addr])),
        )),
        standard_shard_lease(),
    )
    .await;
    let peers = [p1, p2];
    let probe_groups: Vec<u16> = (0..32).collect();
    wait_cluster_settled(&peers, &probe_groups).await;

    // Pick a VaultKey and aggregate ID owned by peer 1 so peer 0 forwards over Zenoh.
    let remote_vkey = {
        let mut chosen = None;
        for gid in 0_u16..32 {
            let candidate = VaultKey {
                group_id: gid,
                slot: 0,
            };
            if peers[1]
                .vaults
                .get(candidate)
                .read_linearizable()
                .await
                .is_ok()
            {
                chosen = Some(candidate);
                break;
            }
        }
        chosen.expect("peer 1 owns at least one shard")
    };
    let remote_agg = {
        let mut chosen = None;
        for idx in 0..32 {
            let candidate = format!("cancel-agg-{idx}");
            if peers[1].counters.get(&candidate).state().await.is_ok() {
                chosen = Some(candidate);
                break;
            }
        }
        chosen.expect("peer 1 owns at least one aggregate key")
    };

    let handle = TokioHandle::current();
    let vaults0 = peers[0].vaults.clone();
    let counters0 = peers[0].counters.clone();

    spawn_blocking(move || {
        let _guard = handle.enter();
        let res_state = assert_cancellation_safe(
            64,
            || {
                let v = vaults0.clone();
                async move { v.get(remote_vkey).ask_routed(AddUnits(1)).await }
            },
            |_step| thread::sleep(Duration::from_millis(2)),
            |_step| {
                handle.block_on(within(async {
                    let _ok = vaults0
                        .get(remote_vkey)
                        .read_linearizable_routed()
                        .await
                        .unwrap();
                }));
            },
        );
        assert!(res_state.unwrap() >= 1);

        let agg_id = remote_agg;
        let res_agg = assert_cancellation_safe(
            64,
            || {
                let c = counters0.clone();
                let id = agg_id.clone();
                async move { c.get(id).handle_routed(ApplyDelta(1)).await }
            },
            |_step| thread::sleep(Duration::from_millis(2)),
            |_step| {
                handle.block_on(within(async {
                    let _ok = counters0.get(&agg_id).state_routed().await.unwrap();
                }));
            },
        );
        assert!(matches!(res_agg.unwrap(), Decision::Changed(_)));
    })
    .await
    .unwrap();

    for peer in peers.into_iter().rev() {
        peer.app.shutdown().await.unwrap();
    }
}

#[derive(Default)]
struct SimplePingActor {
    count: u64,
}

#[bombay::actor]
impl SimplePingActor {
    const fn ping(&mut self) -> u64 {
        self.count += 1;
        self.count
    }
}

async fn drop_future_after_polls<F: Future>(max_pending: usize, fut: F) -> Option<F::Output> {
    let mut fut = pin!(fut);
    let mut seen_pending = 0_usize;
    poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(out) => Poll::Ready(Some(out)),
        Poll::Pending => {
            if seen_pending >= max_pending {
                Poll::Ready(None)
            } else {
                seen_pending += 1;
                Poll::Pending
            }
        }
    })
    .await
}

#[bombay::test(worker_threads = 2)]
async fn cancel_torture_open_app_startup_at_every_pending_poll() {
    let store = Store::new(InMemoryStore::new());
    // Torture `open_app.actor(...)` and `open_app.durable_state(...)` and `open_app.ready()`.
    for pending_budget in 0..16 {
        let mut open = App::begin().store(store.clone()).open().await.unwrap();
        let reg = drop_future_after_polls(
            pending_budget,
            open.durable_state(DurableStateHosting::<VaultBalance>::new()),
        )
        .await;
        let Some(Ok(vaults)) = reg else {
            let after_drop = open.actor(SimplePingActor::default()).await;
            assert!(matches!(after_drop, Err(StartupError::RolledBack)));
            continue;
        };
        let ready_res = drop_future_after_polls(pending_budget, open.ready()).await;
        if let Some(Ok(running)) = ready_res {
            let key = VaultKey {
                group_id: 1,
                slot: 0,
            };
            assert!(vaults.get(key).ask(AddUnits(1)).await.unwrap() >= 1);
            let _report = retired_clean(running).await;
            break;
        }
    }
}

// =============================================================================
// SECTION 3: Attack F Multi-Failure-Mode Lock Release on `[E1, E2, E3]`
// =============================================================================

struct BlockingHoldCommand {
    entered: oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

impl StateCommand<VaultBalance> for BlockingHoldCommand {
    type Reply = i64;

    fn decide(
        self,
        stored: Option<&VaultBalance>,
    ) -> Result<StateEffect<VaultBalance, i64>, VaultError> {
        let _sent = self.entered.send(());
        tokio::task::block_in_place(|| {
            let _released = self.release.recv_timeout(Duration::from_secs(5));
        });
        let next = stored.map_or(0, |v| v.units) + 1;
        Ok(StateEffect::persist(VaultBalance { units: next }, next))
    }
}

#[bombay::test(worker_threads = 4)]
async fn transaction_three_entity_lock_release_across_all_failure_modes() {
    let raw_store = Store::new(InMemoryStore::new());
    let (scripted, script) = ScriptedStore::over(raw_store.clone());
    let mut open = App::begin().store(scripted).open().await.unwrap();
    let vaults = open
        .durable_state(DurableStateHosting::<VaultBalance>::new())
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let e1 = VaultKey {
        group_id: 42,
        slot: 1,
    };
    let e2 = VaultKey {
        group_id: 42,
        slot: 2,
    };
    let e3 = VaultKey {
        group_id: 42,
        slot: 3,
    };
    for key in [e1, e2, e3] {
        assert_eq!(vaults.get(key).ask(AddUnits(100)).await.unwrap(), 100);
    }

    // Mode 1: Duplicate + permuted IDs upgrade Read -> Write and commit without self-deadlock.
    running
        .transaction()
        .read(&vaults, &e3)
        .read(&vaults, &e1)
        .write(&vaults, &e2)
        .write(&vaults, &e1)
        .read(&vaults, &e2)
        .run(|ws| -> Result<(), UserTxAbort> {
            let v1 = ws.get(&vaults, &e1)?.unwrap().units;
            let v2 = ws.get(&vaults, &e2)?.unwrap().units;
            let _v3 = ws.get(&vaults, &e3)?.unwrap().units;
            ws.put(&vaults, &e1, &VaultBalance { units: v1 - 10 })?;
            ws.put(&vaults, &e2, &VaultBalance { units: v2 + 10 })?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(vaults.get(e1).ask(InspectUnits).await.unwrap(), Some(90));
    assert_eq!(vaults.get(e2).ask(InspectUnits).await.unwrap(), Some(110));

    // Mode 2: User closure returns Err after mutating E1 -> E1, E2, E3 unlocked immediately.
    let aborted = running
        .transaction()
        .write(&vaults, &e1)
        .write(&vaults, &e2)
        .write(&vaults, &e3)
        .run(|ws| -> Result<(), UserTxAbort> {
            ws.put(&vaults, &e1, &VaultBalance { units: 0 })?;
            Err(UserTxAbort::Aborted)
        })
        .await;
    assert!(matches!(
        aborted,
        Err(TransactionError::Rejected(UserTxAbort::Aborted))
    ));
    assert_eq!(
        timeout(Duration::from_millis(100), vaults.get(e1).ask(InspectUnits))
            .await
            .unwrap()
            .unwrap(),
        Some(90)
    );

    // Mode 3: Table CAS conflict at commit (`max_retries(0)`) releases E1, E2, E3 immediately.
    script.fault_writes([WriteFault::LoseRace]);
    let conflicted = running
        .transaction()
        .write(&vaults, &e1)
        .write(&vaults, &e2)
        .read(&vaults, &e3)
        .max_retries(0)
        .run(|ws| -> Result<(), UserTxAbort> {
            ws.put(&vaults, &e1, &VaultBalance { units: 80 })?;
            ws.put(&vaults, &e2, &VaultBalance { units: 120 })?;
            Ok(())
        })
        .await;
    assert!(matches!(conflicted, Err(TransactionError::Conflict { .. })));
    for key in [e1, e2, e3] {
        assert!(
            timeout(
                Duration::from_millis(100),
                vaults.get(key).read_linearizable()
            )
            .await
            .unwrap()
            .is_ok()
        );
    }

    // Mode 4: E2 busy past lease_timeout(50ms) after E1 granted turn -> E1 unlocked immediately.
    let (entered_tx, entered_rx) = oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
    let vaults_bg = vaults.clone();
    let bg_hold = tokio::spawn(async move {
        vaults_bg
            .get(e2)
            .ask(BlockingHoldCommand {
                entered: entered_tx,
                release: release_rx,
            })
            .await
    });
    entered_rx.await.unwrap();

    let timed_out = running
        .transaction()
        .write(&vaults, &e1)
        .write(&vaults, &e2)
        .write(&vaults, &e3)
        .lease_timeout(Duration::from_millis(50))
        .run(|_ws| Ok::<_, UserTxAbort>(()))
        .await;
    assert!(matches!(
        timed_out,
        Err(TransactionError::LeaseTimeout { .. })
    ));
    // E1 must NOT remain locked for 5s!
    assert_eq!(
        timeout(Duration::from_millis(100), vaults.get(e1).ask(InspectUnits))
            .await
            .expect("E1 stayed locked after E2 lease timeout!")
            .unwrap(),
        Some(90)
    );
    release_tx.send(()).unwrap();
    drop(bg_hold.await.unwrap());

    // Mode 5: E2 fails hydration/decode (corrupt row on cold entity) mid-prepare -> E1 unlocked!
    let e2_corrupt = VaultKey {
        group_id: 42,
        slot: 20,
    };
    let e3_after = VaultKey {
        group_id: 42,
        slot: 30,
    };
    let vaults_table = script.table(VaultBalance::NAME).unwrap();
    let mut corrupt_batch = TableBatch::builder();
    corrupt_batch.put(
        VaultBalance::key(&e2_corrupt),
        Bytes::from_static(b"\xff\x00corrupt-cbor"),
        None,
    );
    raw_store
        .commit_table_batch(&vaults_table, &corrupt_batch.build().unwrap())
        .await
        .unwrap();

    let participant_err = running
        .transaction()
        .write(&vaults, &e1)
        .write(&vaults, &e2_corrupt)
        .write(&vaults, &e3_after)
        .run(|_ws| Ok::<_, UserTxAbort>(()))
        .await;
    assert!(
        matches!(participant_err, Err(TransactionError::Participant(_))),
        "expected Participant error on corrupt E2: {participant_err:?}"
    );
    assert_eq!(
        timeout(Duration::from_millis(100), vaults.get(e1).ask(InspectUnits))
            .await
            .expect("E1 stayed locked after E2 Participant refusal!")
            .unwrap(),
        Some(90)
    );

    let _report = retired_clean(running).await;
}

// =============================================================================
// SECTION 4: Mandatory `red_witness_*` Failing Reproductions (Kept Failing for `G3`!)
// =============================================================================

/// Attack A (`mnesis_port.rs:199-208,413`, `mnesis_port/read.rs:63-90`):
/// `ClusterSharded` `Entities<A>` fails to claim `PolicyInbox` `StreamAuthority` on read-only
/// takeover (`state` / `state_routed`) AND drops `_shard_stays_here` without `.confirm().await`,
/// allowing a zombie former owner to append events AFTER the new owner took over the shard
/// and served a linearizable read!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_a_clustered_aggregate_readonly_takeover_split_brain() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();
    let shards = ShardCount::new(NonZeroU16::new(3).unwrap());
    let lease = ShardLeaseConfig::standard()
        .lease(Duration::from_millis(600), Duration::from_millis(100))
        .unwrap();

    let (store_a, script_a) = ScriptedStore::over(shared.clone());
    let node_a = boot_cluster_peer(
        StoreConfig::new(store_a).shards(shards),
        None,
        lease.clone(),
    )
    .await;

    let deadline = Instant::now() + Duration::from_secs(5);
    while node_a.counters.get("agg-1").state().await.is_err() {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }
    let first = node_a
        .counters
        .get("agg-1")
        .handle(ApplyDelta(10))
        .await
        .unwrap();
    assert_eq!(first, Decision::Changed(CounterTotal(10)));

    // Freeze Node A's table writes (so its background ShardWorker cannot renew its shard lease),
    // while PolicyInbox event-stream appends remain completely unblocked!
    script_a.hold_writes();
    clock.advance_ms(1_500);
    // Also let real monotonic Instant pass Node A's 500ms serves_until window!
    sleep(Duration::from_millis(700)).await;

    // Node B boots on the shared store, claims the expired shard lease, and performs ONLY
    // a linearizable read (`state_routed` / `state`) without appending!
    let node_b = boot_cluster_peer(StoreConfig::new(shared).shards(shards), None, lease).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let observed_on_b = loop {
        if let Ok(state) = node_b.counters.get("agg-1").state_routed().await {
            break state;
        }
        assert!(Instant::now() < deadline, "Node B never took over shard");
        sleep(Duration::from_millis(15)).await;
    };
    assert_eq!(observed_on_b, CounterTotal(10));

    // Zombie Node A must NOT be allowed to append event 2 after Node B took over the shard
    // (and even after Node A's monotonic `serves_until` window elapsed!).
    let zombie_append = node_a.counters.get("agg-1").handle(ApplyDelta(999)).await;
    script_a.release_writes();

    assert!(
        zombie_append.is_err(),
        "SPLIT-BRAIN: zombie Node A committed {zombie_append:?} after Node B took over shard and served linearizable state_routed() = 10!"
    );

    node_b.app.shutdown().await.unwrap();
    node_a.app.shutdown().await.unwrap();
}

/// Attack B (`durable/sharding/clerk.rs:117`, `durable/sharding/worker.rs:344,578`):
/// `ShardGuard::confirm` trusts host monotonic `Instant::now() < serves_until` while shard
/// leases expire on the store clock (`ManualClock`). When the store clock jumps forward past
/// `lease_ttl + guard`, Node B legitimately claims the shard and commits `V2 = 250`, yet
/// `read_linearizable()` on Node A still returns stale `V1 = 100` from RAM!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_b_store_clock_jump_serves_stale_linearizable_read() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();
    let shards = ShardCount::new(NonZeroU16::new(3).unwrap());
    let lease = standard_shard_lease();

    let node_a = boot_cluster_peer(
        StoreConfig::new(shared.clone()).shards(shards),
        None,
        lease.clone(),
    )
    .await;
    let key = VaultKey {
        group_id: 7,
        slot: 1,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while node_a.vaults.get(key).read_linearizable().await.is_err() {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        node_a.vaults.get(key).ask(AddUnits(100)).await.unwrap(),
        100
    );

    // Store clock jumps forward past `lease_ttl + guard` (10s) while monotonic `Instant` barely moves.
    clock.advance_ms(12_000);

    // Node B claims the expired shard lease and writes V2 = 250.
    let node_b = boot_cluster_peer(StoreConfig::new(shared).shards(shards), None, lease).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while node_b.vaults.get(key).read_linearizable().await.is_err() {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        node_b.vaults.get(key).ask(AddUnits(150)).await.unwrap(),
        250
    );

    // Immediately call `read_linearizable()` on Node A before Node A's 3s worker timer ticks:
    // linearizability forbids returning stale V1 (100) after V2 (250) committed!
    let read_on_a = node_a.vaults.get(key).read_linearizable().await;
    if let Ok(Some(state)) = &read_on_a {
        assert_ne!(
            state.units, 100,
            "STALE LINEARIZABLE READ: Node A returned V1=100 after Node B committed V2=250!"
        );
    }

    node_b.app.shutdown().await.unwrap();
    node_a.app.shutdown().await.unwrap();
}

/// Attack C1 (`durable/sharding/worker.rs:555-601`):
/// With 64 shards (`leases_per_batch = 32` -> 2 claim chunks), if chunk 1 (`shards 0..32`)
/// commits and chunk 2 encounters 1 transient `NotApplied` refusal, `claim_designated` exits
/// via `?` before `adopt()`, forgetting its own committed leases in `self.held` and
/// self-conflicting for the entire 15s `lease_ttl`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_c1_partial_claim_self_conflict_blackout() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let raw = InMemoryStore::new().with_clock(ticks).into_store();
    let (rig_store, controller) = RigStore::wrap(raw);
    // Simulate Fjall's 64-key point-lock budget (`leases_per_batch = 64 / 2 = 32` -> 2 chunks)
    // and fail chunk index 1 (shards 32..64) once with transient NotApplied!
    controller.set_point_lock_keys(NonZeroUsize::new(64).unwrap());
    controller.fail_lease_claim_chunk(1);

    let shards = ShardCount::new(NonZeroU16::new(64).unwrap());
    let lease = ShardLeaseConfig::standard()
        .lease(Duration::from_secs(15), Duration::from_secs(3))
        .unwrap()
        .acquisition_patience(Duration::from_millis(250));

    let node = boot_cluster_peer(StoreConfig::new(rig_store).shards(shards), None, lease).await;

    // Give ShardWorker plenty of time (400ms) to finish its ~50ms retry pass against a healthy store.
    sleep(Duration::from_millis(400)).await;

    // Find a VaultKey mapping to shard 0 (inside chunk 0, which committed on pass 1!).
    let shard_zero_key = (0_u16..1_000)
        .find(|gid| independent_reference_shard(&gid.to_be_bytes(), 64) == 0)
        .map(|group_id| VaultKey { group_id, slot: 0 })
        .unwrap();

    let probe = node.vaults.get(shard_zero_key).read_linearizable().await;
    assert_eq!(
        probe.unwrap(),
        None,
        "SELF-CONFLICT BLACKOUT: 1 transient NotApplied on chunk 2 locked Node A out of its own committed shard 0 for full 15s TTL"
    );

    node.app.shutdown().await.unwrap();
}

/// Attack C2 (`durable/sharding/worker.rs:505-513`):
/// `hand_off` removes leaving shards from `self.held` BEFORE `self.release(&left).await?`
/// succeeds. One transient `NotApplied` refusal on the release batch permanently drops `left`,
/// leaving the shard's unexpired term row stranded in storage so neither node serves it!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_c2_handoff_transient_refusal_strands_unreleased_lease() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();
    let (rig_a, controller_a) = RigStore::wrap(shared.clone());
    let shards = ShardCount::new(NonZeroU16::new(2).unwrap());
    let lease = ShardLeaseConfig::standard()
        .lease(Duration::from_secs(3), Duration::from_millis(600))
        .unwrap()
        .acquisition_patience(Duration::from_millis(200));

    let node_a = boot_cluster_peer(
        StoreConfig::new(rig_a).shards(shards),
        Some(mesh_identity(
            NODE_ALPHA,
            Network::router(ConnectionEndpoints::new(vec!["127.0.0.1:0".to_owned()])),
        )),
        lease.clone(),
    )
    .await;
    let [addr] = node_a.app.bound_locators().try_into().unwrap();

    // Wait until Node A holds both shards 0 and 1.
    let key_s0 = (0_u16..200)
        .find(|gid| independent_reference_shard(&gid.to_be_bytes(), 2) == 0)
        .map(|group_id| VaultKey { group_id, slot: 0 })
        .unwrap();
    let key_s1 = (0_u16..200)
        .find(|gid| independent_reference_shard(&gid.to_be_bytes(), 2) == 1)
        .map(|group_id| VaultKey { group_id, slot: 0 })
        .unwrap();
    for key in [key_s0, key_s1] {
        let deadline = Instant::now() + Duration::from_secs(5);
        while node_a.vaults.get(key).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }
    }

    // Arm 1 transient NotApplied on Node A's release_lease write when Node B joins.
    controller_a.fail_next_lease_release();
    let node_b = boot_cluster_peer(
        StoreConfig::new(shared).shards(shards),
        Some(mesh_identity(
            NODE_BETA,
            Network::client(ConnectionEndpoints::new(vec![addr])),
        )),
        lease,
    )
    .await;

    // Wait 1.1s (> renew_every = 800ms, while ManualClock is stationary so the 3,000ms store
    // lease never expires in storage!) so Node A runs `hand_off()`, removes the leaving shard
    // from `self.held`, and fails `release_lease` once!
    sleep(Duration::from_millis(1_100)).await;
    node_a.vaults.get(key_s0).read().await.unwrap();

    let s0_served = node_a.vaults.get(key_s0).read_linearizable().await.is_ok()
        || node_b.vaults.get(key_s0).read_linearizable().await.is_ok();
    let s1_served = node_a.vaults.get(key_s1).read_linearizable().await.is_ok()
        || node_b.vaults.get(key_s1).read_linearizable().await.is_ok();

    assert!(
        s0_served && s1_served,
        "STRANDED HANDOFF LEASE: transient release refusal left shard unserved by both nodes (s0={s0_served}, s1={s1_served})"
    );

    node_b.app.shutdown().await.unwrap();
    node_a.app.shutdown().await.unwrap();
}

/// Attack C3 (`durable/sharding/worker.rs:441-462`):
/// When previous assigner Node A crashes and ALL its leases + member heartbeat row expire in
/// the store (`ManualClock::advance_ms`), newly booted assigner Node B starts with an empty
/// `self.heartbeats` map (`silent == false`), so its first assignment pass treats dead Node A's
/// expired member row as LIVE and leaves 7/8 of the cluster assigned to dead Node A!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_c3_new_assigner_first_pass_assigns_shards_to_expired_dead_member() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();
    let shards = ShardCount::new(NonZeroU16::new(8).unwrap());
    let lease = ShardLeaseConfig::standard()
        .lease(Duration::from_secs(15), Duration::from_secs(3))
        .unwrap()
        .acquisition_patience(Duration::from_millis(250));

    let (store_a, script_a) = ScriptedStore::over(shared.clone());
    let node_a = boot_cluster_peer(
        StoreConfig::new(store_a).shards(shards),
        None,
        lease.clone(),
    )
    .await;

    let keys_all_shards: Vec<VaultKey> = (0_u16..8)
        .map(|target_shard| {
            let group_id = (0_u16..500)
                .find(|gid| independent_reference_shard(&gid.to_be_bytes(), 8) == target_shard)
                .unwrap();
            VaultKey { group_id, slot: 0 }
        })
        .collect();

    for &key in &keys_all_shards {
        let deadline = Instant::now() + Duration::from_secs(5);
        while node_a.vaults.get(key).read_linearizable().await.is_err() {
            assert!(Instant::now() < deadline);
            sleep(Duration::from_millis(10)).await;
        }
    }

    // Node A freezes (crashes abruptly without calling `leave()`) and ALL its store TTLs expire!
    script_a.hold_writes();
    clock.advance_ms(20_000);

    // Node B boots: every lease and heartbeat of Node A is ALREADY expired in the store,
    // so Node B's first boot round (< 400ms, well before the 4s `renew_every` timer) MUST
    // claim all 8 shards instead of assigning 7/8 of them to dead Node A!
    let node_b = boot_cluster_peer(StoreConfig::new(shared).shards(shards), None, lease).await;
    sleep(Duration::from_millis(300)).await;

    let mut served_count = 0_usize;
    for &key in &keys_all_shards {
        if node_b.vaults.get(key).read_linearizable().await.is_ok() {
            served_count += 1;
        }
    }
    script_a.release_writes();

    assert_eq!(
        served_count, 8,
        "DEAD-MEMBER ASSIGNMENT: newly elected assigner Node B only claimed {served_count}/8 shards on first pass and assigned the rest to expired dead Node A!"
    );

    node_b.app.shutdown().await.unwrap();
    node_a.app.shutdown().await.unwrap();
}

struct ProjectedCountersTable;

impl StateTableSchema for ProjectedCountersTable {
    const NAME: &'static str = "projected_counters";
}

struct VersionedProjector {
    tag: u8,
}

impl TableProjector for VersionedProjector {
    type Event = CounterDelta;
    type Tables = ProjectedCountersTable;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, ProjectedCountersTable>,
        batch: &[ProjectedEvent<CounterDelta>],
    ) -> Result<TableChangeset<ProjectedCountersTable>, Infallible> {
        let mut changes = TableChangeset::new();
        let row_id = table_key(b"summary");
        let Ok(existing) = tables.get::<ProjectedCountersTable, _>(&row_id).await else {
            return Ok(changes);
        };
        let prev_total = existing
            .as_ref()
            .and_then(|e| e.value.get(1..9))
            .map_or(0_i64, decode_i64);
        let delta: i64 = batch
            .iter()
            .map(|ev| match ev.event {
                CounterDelta::Added(d) => d,
            })
            .sum();
        let mut buf = [0_u8; 9];
        buf[0] = self.tag;
        buf[1..].copy_from_slice(&(prev_total + delta).to_be_bytes());
        changes
            .on::<ProjectedCountersTable, _>()
            .put(row_id, Bytes::copy_from_slice(&buf), None);
        Ok(changes)
    }
}

/// Attack D1 (`application/table_projection.rs:195-213`, `durable/table_follower.rs:367-372`):
/// Under `ProjectionSchemaPolicy::FailClosed` and `TableProjectionOwner::ClusterLease`,
/// when Node N (`schema_version = 1`) holds the active lease and has written a v1 checkpoint,
/// booting standby Node N+1 (`schema_version = 2`) during a rolling upgrade immediately crashes
/// with `SchemaMismatch` instead of waiting peacefully on `ProjectionStatus::Standby`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_d1_cluster_lease_standby_crashes_on_schema_mismatch() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();

    let mut open_v1 = App::begin().store(shared.clone()).open().await.unwrap();
    let counters = open_v1.entity(ShardedCounter).await.unwrap();
    let proj_v1 = open_v1
        .table_projection(
            TableProjectionHosting::new(
                protocol_name("rolling-proj"),
                TableProjectionOwner::ClusterLease {
                    lease_ttl: Duration::from_secs(10),
                },
                VersionedProjector { tag: 1 },
            )
            .schema_version(NonZeroU32::new(1).unwrap())
            .on_schema_mismatch(ProjectionSchemaPolicy::FailClosed),
        )
        .await
        .unwrap();
    let running_v1 = open_v1.ready().await.unwrap();

    counters.get("c1").handle(ApplyDelta(25)).await.unwrap();
    proj_v1
        .follower()
        .catch_up(Duration::from_secs(5))
        .await
        .unwrap();

    // Rolling upgrade: Node N+1 (`schema_version = 2`) boots as standby while Node N holds the lease.
    let mut open_v2 = App::begin().store(shared).open().await.unwrap();
    let standby_v2 = open_v2
        .table_projection(
            TableProjectionHosting::new(
                protocol_name("rolling-proj"),
                TableProjectionOwner::ClusterLease {
                    lease_ttl: Duration::from_secs(10),
                },
                VersionedProjector { tag: 2 },
            )
            .schema_version(NonZeroU32::new(2).unwrap())
            .on_schema_mismatch(ProjectionSchemaPolicy::FailClosed),
        )
        .await;

    assert!(
        standby_v2.is_ok(),
        "ROLLING DEPLOY CRASH: standby v2 replica crashed at startup while v1 active leader held ClusterLease: {:?}",
        standby_v2.err()
    );

    if let Ok(proj_v2) = standby_v2 {
        assert_eq!(proj_v2.follower().status(), ProjectionStatus::Standby);
        open_v2.shutdown().await.unwrap();
    }
    running_v1.shutdown().await.unwrap();
}

/// Attack D2 (`durable/projection_sink.rs:322-336`, `durable/table_follower.rs:367-372`):
/// Under `ProjectionSchemaPolicy::RebuildOnMismatch` and `TableProjectionOwner::ClusterLease`,
/// after Node N+1 (`schema_version = 2`) builds the v2 projected table, if older Node N
/// (`schema_version = 1`) wins the lease during a rolling deploy / lease expiry, older Node N
/// WIPES the v2 projected table and DOWNGRADES the schema back to v1!
#[bombay::test(worker_threads = 2)]
async fn red_witness_attack_d2_cluster_lease_rebuild_on_mismatch_downgrades_and_wipes_v2_table() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let shared = InMemoryStore::new().with_clock(ticks).into_store();

    // Node N+1 (schema_version = 2) boots first, projects an event with v2 tag (2), and pauses/releases.
    let mut open_v2 = App::begin().store(shared.clone()).open().await.unwrap();
    let counters = open_v2.entity(ShardedCounter).await.unwrap();
    let proj_v2 = open_v2
        .table_projection(
            TableProjectionHosting::new(
                protocol_name("downgrade-proj"),
                TableProjectionOwner::ClusterLease {
                    lease_ttl: Duration::from_secs(6),
                },
                VersionedProjector { tag: 2 },
            )
            .schema_version(NonZeroU32::new(2).unwrap())
            .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
        )
        .await
        .unwrap();
    let running_v2 = open_v2.ready().await.unwrap();

    counters.get("c1").handle(ApplyDelta(50)).await.unwrap();
    proj_v2
        .follower()
        .catch_up(Duration::from_secs(5))
        .await
        .unwrap();

    let row_v2 = proj_v2
        .table::<ProjectedCountersTable, _>()
        .get(&table_key(b"summary"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_v2.value[0], 2, "v2 projector wrote tag 2");

    // Transient lease expiry during rolling deploy while an older v1 pod is still running:
    running_v2.shutdown().await.unwrap();

    let mut open_v1 = App::begin().store(shared).open().await.unwrap();
    let v1_res = open_v1
        .table_projection(
            TableProjectionHosting::new(
                protocol_name("downgrade-proj"),
                TableProjectionOwner::ClusterLease {
                    lease_ttl: Duration::from_secs(6),
                },
                VersionedProjector { tag: 1 },
            )
            .schema_version(NonZeroU32::new(1).unwrap())
            .on_schema_mismatch(ProjectionSchemaPolicy::RebuildOnMismatch),
        )
        .await;

    if let Ok(proj_v1) = v1_res {
        let running_v1 = open_v1.ready().await.unwrap();
        drop(
            proj_v1
                .follower()
                .catch_up(Duration::from_millis(300))
                .await,
        );
        let row_after = proj_v1
            .table::<ProjectedCountersTable, _>()
            .get(&table_key(b"summary"))
            .await
            .unwrap()
            .unwrap();
        let tag_after = row_after.value[0];
        running_v1.shutdown().await.unwrap();
        assert_eq!(
            tag_after, 2,
            "SCHEMA DOWNGRADE WIPE: older v1 replica wiped v2 projected table and downgraded it back to v1!"
        );
    }
}

struct ShutdownFlagBehavior {
    on_stop: Arc<AtomicBool>,
}

impl BehaviorBase for ShutdownFlagBehavior {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for ShutdownFlagBehavior {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = User<MailAddr, Never>;
    type Sends = NoSends;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {}
    }
}

fn tracked_stop_actor(on_stop: Arc<AtomicBool>) -> FinalizeOnShutdown<ShutdownFlagBehavior> {
    ShutdownFlagBehavior { on_stop }.finalize_on_shutdown(|state, _turn| {
        state.on_stop.store(true, Ordering::Release);
        Actions::stop()
    })
}

/// Attack E (`application/open_app.rs:135-143`, `local/execution.rs:34-39`):
/// On `RuntimeConfig::current_thread()` (`#[bombay::test]` / `#[bombay::main(current_thread)]`),
/// when an early `?` error drops `OpenApp` right before the entrypoint returns, `BootSlot::drop`
/// spawns a detached task (`runtime.spawn`) that is NEVER polled before `block_on` exits,
/// skipping Actor 1's graceful shutdown (`finalize_on_shutdown` / `on_stop`)!
#[test]
fn red_witness_attack_e_open_app_drop_on_current_thread_skips_actor_on_stop_retirement() {
    // Control: explicit `open.shutdown().await` on `current_thread` runs `finalize_on_shutdown`.
    let control_stopped = Arc::new(AtomicBool::new(false));
    let control_flag = Arc::clone(&control_stopped);
    run_test(async move {
        let mut open = App::begin().open().await.unwrap();
        let _actor = open.actor(tracked_stop_actor(control_flag)).await.unwrap();
        open.shutdown().await.unwrap();
    });
    assert!(control_stopped.load(Ordering::Acquire));

    let on_stop_ran = Arc::new(AtomicBool::new(false));
    let flag_for_run = Arc::clone(&on_stop_ran);

    let boot_outcome: Result<(), &'static str> = run_test(async move {
        let mut open = App::begin().open().await.map_err(|_err| "open failed")?;
        let _tracked = open
            .actor(tracked_stop_actor(flag_for_run))
            .await
            .map_err(|_err| "tracked failed")?;

        // Simulate early `?` config/seed failure before `open.ready().await`:
        Err("early boot error before ready()")
    });

    assert_eq!(boot_outcome, Err("early boot error before ready()"));
    assert!(
        on_stop_ran.load(Ordering::Acquire),
        "UNPOLLED RETIREMENT: dropping OpenApp on current_thread early `?` exit never ran actor shutdown before runtime exited!"
    );
}

/// Attack F (Brand-New Discovery 1 — `durable_state/forward.rs:48-50`, `aggregate/forward.rs:131-133`):
/// Right after `OpenApp::ready().await` completes on a joining cluster node, its local
/// `ShardRouteTable` is still `Unassigned` until `ShardWorker` finishes its background roster scan.
/// A routed call (`ask_routed`) made immediately on the `RunningApp` sees `self.away() == None`,
/// falls through to `self.ask()`, waits in `ShardClerk::admit()` until the roster publishes
/// `Elsewhere(peer)`, and then FAILS with `ShardRefusal::NotOwned` instead of forwarding to `peer`!
#[bombay::test(worker_threads = 4)]
async fn red_witness_attack_f_routed_call_right_after_ready_fails_not_owned_instead_of_forwarding()
{
    let shared = Store::new(InMemoryStore::new());
    let shards = ShardCount::new(NonZeroU16::new(3).unwrap());
    let lease = standard_shard_lease();

    let node_1 = boot_cluster_peer(
        StoreConfig::new(shared.clone()).shards(shards),
        Some(mesh_identity(
            NODE_ALPHA,
            Network::router(ConnectionEndpoints::new(vec!["127.0.0.1:0".to_owned()])),
        )),
        lease.clone(),
    )
    .await;
    let [addr] = node_1.app.bound_locators().try_into().unwrap();

    let key = VaultKey {
        group_id: 1,
        slot: 0,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while node_1.vaults.get(key).read_linearizable().await.is_err() {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(node_1.vaults.get(key).ask(AddUnits(50)).await.unwrap(), 50);

    // Hold Node 2's initial background roster read just long enough for `ready().await` to finish.
    let (rig_2, controller_2) = RigStore::wrap(shared);
    controller_2.set_roster_gate(RosterGate::Paused);
    let node_2 = boot_cluster_peer(
        StoreConfig::new(rig_2).shards(shards),
        Some(mesh_identity(
            NODE_BETA,
            Network::client(ConnectionEndpoints::new(vec![addr])),
        )),
        lease,
    )
    .await;

    let release_ctrl = controller_2.clone();
    tokio::spawn(async move {
        sleep(Duration::from_millis(25)).await;
        release_ctrl.set_roster_gate(RosterGate::Open);
    });

    // `node_2.app` is a `RunningApp` (`ready()` succeeded!), so `ask_routed` MUST route to `node_1`!
    let routed_res = node_2.vaults.get(key).ask_routed(AddUnits(10)).await;

    node_2.app.shutdown().await.unwrap();
    node_1.app.shutdown().await.unwrap();

    assert_eq!(
        routed_res.unwrap(),
        60,
        "ask_routed on a ready RunningApp failed with NotOwned instead of forwarding once routes published!"
    );
}

/// Attack F (Brand-New Discovery 2 — `durable/transaction/rows.rs:90-103`):
/// `TxWorkspace::get` promises to return `None` when an entity's state has expired and to see
/// its own writes, yet `WorkspaceRow::content` skips expiry filtering on `RowChange::Put`,
/// returning `Some(state)` for an already-expired `put_until` timestamp that immediately reads
/// as `None` via `read_linearizable()` right after commit!
#[bombay::test]
async fn red_witness_attack_f_tx_workspace_put_until_expired_visible_to_get() {
    let manual = ManualPersistentClock::starting_at(PersistentTimestamp::from_unix_millis(10_000));
    let mut open = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let vaults = open
        .durable_state(DurableStateHosting::<VaultBalance>::new().clock(manual.clock()))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let key = VaultKey {
        group_id: 1,
        slot: 1,
    };
    let already_expired = PersistentTimestamp::from_unix_millis(5_000);
    let seen_inside_tx = running
        .transaction()
        .write(&vaults, &key)
        .run(|ws| -> Result<Option<VaultBalance>, WorkspaceError> {
            ws.put_until(&vaults, &key, &VaultBalance { units: 77 }, already_expired)?;
            ws.get(&vaults, &key)
        })
        .await
        .unwrap();

    let seen_after_commit = vaults.get(key).read_linearizable().await.unwrap();
    assert_eq!(seen_after_commit, None);
    assert_eq!(
        seen_inside_tx, None,
        "TxWorkspace::get returned already-expired row {seen_inside_tx:?} written via put_until, contradicting post-commit read_linearizable() == None!"
    );

    let _report = retired_clean(running).await;
}

// =============================================================================
// Supplemental Full-Repository `TRAP-F1-*` & `TRAP-F2-18` `red_witness_*` Suite
// =============================================================================

/// `[TRAP-F1-1]` (`entity/task_group.rs:190`, `entity/runtime.rs:959`):
/// Every command delivered to an entity (`VirtualActors` / `StateEntities` / `Entities`)
/// spawns a lifecycle delivery task tracked via `EntityTaskRecord::Unjoined(JoinHandle)` that
/// is NEVER reaped while the family lives, leaking heap linearly per completed command!
#[bombay::test]
async fn red_witness_trap_f1_1_entity_lifecycle_tasks_unreaped() {
    let _tag_guard = AllocTagScope::enter(1);
    let mut open = App::begin().open().await.unwrap();
    let virtuals = open
        .actor(VirtualActorsSpec::<SimplePingActor, u64>::new(
            VirtualActorPolicy::standard(),
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let handle = virtuals.for_key(&1);
    for _ in 0..64 {
        assert!(handle.ping().await.unwrap() >= 1);
    }
    yield_now().await;

    let base_live = TAGGED_ALLOC.live_bytes(1);
    for _ in 0..2_500 {
        let _ = handle.ping().await.unwrap();
    }
    for _ in 0..8 {
        yield_now().await;
    }
    let after_live = TAGGED_ALLOC.live_bytes(1);
    let retained = after_live - base_live;

    running.shutdown().await.unwrap();

    assert!(
        retained < 48 * 1024,
        "TRAP-F1-1 LEAK: 2,500 completed VirtualActor calls on 1 resident key retained {retained} bytes of unreaped EntityTaskGroup JoinHandles!"
    );
}

/// `[TRAP-F1-3]` (`application/follower.rs:119-173`, `custody.rs:442`, `durable/sharding/worker.rs:218`):
/// One transient store scan glitch (`ErrorProvenance::Store`) kills `ShardWorker` permanently
/// while `running.shutdown_signal().is_triggered()` remains `false` and `supervision_tree()`
/// reports `Active`, leaving a silent zombie application!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_3_shard_worker_dies_silently_on_transient_scan_error() {
    let clock = Arc::new(ManualClock::new(1_000_000));
    let ticks: Arc<ManualClock> = Arc::clone(&clock);
    let raw = InMemoryStore::new().with_clock(ticks).into_store();
    let (rig_store, controller) = RigStore::wrap(raw);
    let shards = ShardCount::new(NonZeroU16::new(2).unwrap());
    let lease = ShardLeaseConfig::standard()
        .lease(Duration::from_millis(600), Duration::from_millis(100))
        .unwrap()
        .acquisition_patience(Duration::from_millis(200));

    let node = boot_cluster_peer(StoreConfig::new(rig_store).shards(shards), None, lease).await;
    let key = VaultKey {
        group_id: 1,
        slot: 0,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while node.vaults.get(key).read_linearizable().await.is_err() {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }

    // Inject ONE transient scan error on `__bombay_cluster_members` for the next worker round!
    controller.fail_next_scan_on("__bombay_cluster_members");
    sleep(Duration::from_millis(500)).await;

    let recovered = node.vaults.get(key).ask(AddUnits(1)).await.is_ok();
    let surfaced_stop = node.app.shutdown_signal().is_triggered();

    drop(node.app.shutdown().await);
    assert!(
        recovered || surfaced_stop,
        "TRAP-F1-3 SILENT ZOMBIE: ShardWorker died permanently on 1 transient scan glitch, refused all traffic, AND left shutdown_signal().is_triggered() == false!"
    );
}

#[derive(Default)]
struct EphemeralChild {
    ticks: u64,
}

#[bombay::actor]
impl EphemeralChild {
    const fn step(&mut self) -> u64 {
        self.ticks += 1;
        self.ticks
    }
}

/// `[TRAP-F1-6]` (`capabilities/children.rs:673-674`):
/// `ChildBinding` (`creations` + `creation_order`) never reaps stopped child rows while the
/// creator lives, retaining every dead child's `ActorRef`, `Mailbox`, and `Observation`!
#[bombay::test]
async fn red_witness_trap_f1_6_child_creation_rows_unreaped_in_dynamic_supervisor() {
    let _tag_guard = AllocTagScope::enter(2);
    let mut open = App::begin().open().await.unwrap();
    let sup = open
        .dynamic_supervisor::<EphemeralChild, u64>(DynamicSupervisorPolicy::standard())
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    for idx in 0..32_u64 {
        let child = sup
            .start_ready(idx, EphemeralChild::default())
            .await
            .unwrap();
        assert_eq!(child.actor.step().await.unwrap(), 1);
        sup.stop(idx).await.unwrap();
    }
    yield_now().await;

    let base_live = TAGGED_ALLOC.live_bytes(2);
    for idx in 32..632_u64 {
        let child = sup
            .start_ready(idx, EphemeralChild::default())
            .await
            .unwrap();
        assert_eq!(child.actor.step().await.unwrap(), 1);
        sup.stop(idx).await.unwrap();
    }
    for _ in 0..16 {
        yield_now().await;
    }
    let after_live = TAGGED_ALLOC.live_bytes(2);
    let retained = after_live - base_live;

    drop(running.shutdown().await);
    assert!(
        retained < 96 * 1024,
        "TRAP-F1-6 LEAK: 600 spawned-and-stopped DynamicSupervisor children retained {retained} bytes in ChildBinding after all children stopped!"
    );
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
enum ForeignPoisonEvent {
    Poisoned(String),
}

#[derive(Clone, Default, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ForeignPoisonState(usize);

impl AggregateState for ForeignPoisonState {
    type Event = ForeignPoisonEvent;

    fn initial() -> Self {
        Self(0)
    }

    fn apply(self, _: &ForeignPoisonEvent) -> Self {
        Self(self.0 + 1)
    }
}

#[mnesis::aggregate(state = ForeignPoisonState, error = Infallible, id = String)]
struct UnnamedDedicatedAggregate;

struct WritePoison;

impl Handle<WritePoison> for UnnamedDedicatedAggregate {
    fn handle(
        _: &ForeignPoisonState,
        _: WritePoison,
    ) -> Result<Option<Events<ForeignPoisonEvent>>, Infallible> {
        Ok(Some(Events::new(ForeignPoisonEvent::Poisoned(
            "corrupted".to_owned(),
        ))))
    }
}

/// `[TRAP-F1-9]` (`durable/namespace.rs:282`, `application/store_claim.rs:118`):
/// Sharing one store between an unnamed `Dedicated` aggregate and a named `.family("counters")`
/// aggregate allows a crafted entity ID on the unnamed aggregate to collide directly with and
/// corrupt the named family's underlying stream!
#[bombay::test]
async fn red_witness_trap_f1_9_unnamed_dedicated_aggregate_id_collides_with_named_family_stream() {
    let mut open = App::begin()
        .store(InMemoryStore::new())
        .open()
        .await
        .unwrap();
    let unnamed = open.entity(UnnamedDedicatedAggregate).await.unwrap();
    let named_res = open
        .entity(ShardedCounter.family(protocol_name("counters")))
        .await;

    // Either OpenApp must refuse mixing unframed Dedicated with DedicatedFamily on one store,
    // OR `unnamed` must never be able to address `FAMILY_STREAM_PREFIX` keys!
    if let Ok(named) = named_res {
        let running = open.ready().await.unwrap();
        named.get("target-1").handle(ApplyDelta(42)).await.unwrap();

        // Craft valid UTF-8 entity ID matching `FAMILY_STREAM_PREFIX + len("counters") + "counters" + "target-1"`!
        let mut raw_collision = b"bombay/durable/family/v1\0".to_vec();
        raw_collision.extend_from_slice(&8_u64.to_be_bytes());
        raw_collision.extend_from_slice(b"counterstarget-1");
        let colliding_id = String::from_utf8(raw_collision).unwrap();

        drop(unnamed.get(colliding_id).handle(WritePoison).await);

        let read_named = named.get("target-1").state().await;
        assert_eq!(
            read_named.expect("unnamed Dedicated entity corrupted named family stream!"),
            CounterTotal(42)
        );
        drop(running.shutdown().await);
    } else {
        open.shutdown().await.unwrap();
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
struct ReactionSagaState {
    seen: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, DomainEvent)]
enum ReactionSagaEvent {
    Observed(i64),
}

impl AggregateState for ReactionSagaState {
    type Event = ReactionSagaEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, _: &ReactionSagaEvent) -> Self {
        Self {
            seen: self.seen + 1,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct SagaJobPayload(u64);

impl Message for SagaJobPayload {}

#[mnesis::aggregate(state = ReactionSagaState, error = Infallible, id = String)]
struct WatcherSaga;

impl Saga for WatcherSaga {
    type CorrelationKey = String;
    type Command = SagaJobPayload;

    fn intent_for(_: &ReactionSagaEvent) -> Option<SagaJobPayload> {
        None
    }
}

impl React<CounterDelta> for WatcherSaga {
    fn correlate(_: &CounterDelta) -> Option<String> {
        Some("singleton".to_owned())
    }

    fn react(
        _: &ReactionSagaState,
        event: &CounterDelta,
    ) -> Result<Option<Events<ReactionSagaEvent>>, Infallible> {
        let CounterDelta::Added(v) = *event;
        Ok(Some(Events::new(ReactionSagaEvent::Observed(v))))
    }
}

struct SagaOutQueue;

impl JobQueueSchema for SagaOutQueue {
    const NAME: &'static str = "saga_out";
    type Payload = SagaJobPayload;
}

struct NoopSagaQueueWorker;

impl JobWorker<SagaOutQueue> for NoopSagaQueueWorker {
    type Error = Infallible;

    fn run(
        &self,
        _: JobAttempt<SagaJobPayload>,
    ) -> impl Future<Output = Result<JobOutcome, Infallible>> {
        ready(Ok(JobOutcome::Done))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("boot refused")]
struct BootRefusal;

struct FailingBootActor;

#[bombay::actor(message = Never, error = BootRefusal)]
impl FailingBootActor {
    fn init(&mut self) -> BehaviorActed<Self> {
        Err(BootRefusal)
    }
}

/// `[TRAP-F1-10]` (`application/saga.rs:296`, `application/follower.rs:174-176`):
/// Replica B claims the saga cursor epoch during `OpenApp::saga(...)` BEFORE later registrations
/// succeed. When Replica B subsequently rolls back on a failed registration, Replica A's live
/// saga worker has ALREADY been permanently deposed (`SagaCursorStatus::Superseded`) and exits
/// without triggering `ShutdownSignal`, leaving ZERO active saga workers in the cluster!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_10_failed_second_saga_startup_kills_live_saga_permanently() {
    let shared = Store::new(InMemoryStore::new());
    let timings = JobTimings::standard(Duration::from_secs(30)).unwrap();

    let mut open_a = App::begin().store(shared.clone()).open().await.unwrap();
    let counters_a = open_a
        .entity(ShardedCounter.family(protocol_name("src-counters")))
        .await
        .unwrap();
    let saga_a = open_a
        .saga(
            SagaHosting::new(WatcherSaga, protocol_name("watcher-saga"))
                .on_queue(
                    JobQueueHosting::new(NoopSagaQueueWorker, timings)
                        .intake_start(IntakeStart::Beginning),
                )
                .react_from_family::<CounterDelta, 0>(protocol_name("src-counters")),
        )
        .await
        .unwrap();
    let running_a = open_a.ready().await.unwrap();

    counters_a.get("k1").handle(ApplyDelta(1)).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while saga_a.processed_count() < 1 {
        assert!(Instant::now() < deadline);
        sleep(Duration::from_millis(10)).await;
    }

    // Replica B starts on the same store, registers `saga` (stealing cursor epoch 2!),
    // and then FAILS its next actor registration, rolling Replica B completely back!
    let mut open_b = App::begin().store(shared).open().await.unwrap();
    let _saga_b = open_b
        .saga(
            SagaHosting::new(WatcherSaga, protocol_name("watcher-saga"))
                .on_queue(
                    JobQueueHosting::new(NoopSagaQueueWorker, timings)
                        .intake_start(IntakeStart::Beginning),
                )
                .react_from_family::<CounterDelta, 0>(protocol_name("src-counters")),
        )
        .await
        .unwrap();
    let failed_b = open_b.actor(FailingBootActor.stop_on_shutdown()).await;
    assert!(failed_b.is_err());

    // Append event 2 on live Replica A: either Replica A must continue/reclaim reactions OR
    // Replica A must surface stoppage — NEVER silently drop all future saga reactions forever!
    counters_a.get("k1").handle(ApplyDelta(2)).await.unwrap();
    sleep(Duration::from_millis(300)).await;

    let handled_second_event = saga_a.processed_count() >= 2;
    let signaled_stop = running_a.shutdown_signal().is_triggered();
    let status = saga_a.status();

    drop(running_a.shutdown().await);
    assert!(
        handled_second_event || signaled_stop,
        "TRAP-F1-10 PERMANENT SAGA HALT: rolled-back Replica B killed live Replica A (status={status:?}), count stuck at 1, and shutdown_signal is false!"
    );
    assert_eq!(saga_a.processed_count(), 2);
}

struct GatedStopProjector {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl TableProjector for GatedStopProjector {
    type Event = CounterDelta;
    type Tables = ProjectedCountersTable;
    type Error = Infallible;

    async fn plan_batch(
        &self,
        tables: &ProjectionTables<'_, ProjectedCountersTable>,
        batch: &[ProjectedEvent<CounterDelta>],
    ) -> Result<TableChangeset<ProjectedCountersTable>, Infallible> {
        self.entered.notify_one();
        self.release.notified().await;
        let mut changes = TableChangeset::new();
        let row_id = table_key(b"summary");
        let Ok(existing) = tables.get::<ProjectedCountersTable, _>(&row_id).await else {
            return Ok(changes);
        };
        let prev_total = existing
            .as_ref()
            .and_then(|e| e.value.get(1..9))
            .map_or(0_i64, decode_i64);
        let delta: i64 = batch
            .iter()
            .map(|ev| match ev.event {
                CounterDelta::Added(d) => d,
            })
            .sum();
        let mut buf = [0_u8; 9];
        buf[0] = 1;
        buf[1..].copy_from_slice(&(prev_total + delta).to_be_bytes());
        changes
            .on::<ProjectedCountersTable, _>()
            .put(row_id, Bytes::copy_from_slice(&buf), None);
        Ok(changes)
    }
}

/// `[TRAP-F1-11]` (`durable/table_projection.rs:343-355`):
/// `ProjectionTables::observe` ignores `Err(StateTableReadError::Stopped)` (`setback = None`),
/// so when a table custodian closes admission (`slots.close()`) while `plan_batch` is still in
/// flight across a tight `ShutdownBudget`, `TableFollower` commits the durable checkpoint
/// directly to the store with an empty `TableChangeset`, permanently losing unprojected events!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_11_table_projection_checkpoints_past_stopped_table_read() {
    let raw = Store::new(InMemoryStore::new());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let budget = ShutdownBudget::new(Duration::from_millis(60), Duration::from_millis(20)).unwrap();
    let mut open = App::begin()
        .store(raw.clone())
        .shutdown_budget(budget)
        .open()
        .await
        .unwrap();
    let counters = open.entity(ShardedCounter).await.unwrap();
    let _proj = open
        .table_projection(TableProjectionHosting::new(
            protocol_name("lossy-proj"),
            TableProjectionOwner::SharedSingleCheckpoint,
            GatedStopProjector {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            },
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    // Append an event and wait until `plan_batch` is paused just before `tables.get(...)`.
    counters.get("c1").handle(ApplyDelta(99)).await.unwrap();
    within(entered.notified()).await;

    // Retire with a 60ms budget: the abandoned `TableFollower` outlives `ProjectedCountersTable`'s
    // custodian (`slots.close()`), so when `release` fires, `tables.get(...)` returns
    // `Err(StateTableReadError::Stopped)` and `TableFollower` commits an empty changeset + advanced checkpoint!
    drop(running.shutdown().await);
    release.notify_waiters();
    sleep(Duration::from_millis(80)).await;

    // Restart a clean application on `raw` store: the event MUST be projected now (`99`)!
    let mut reopen = App::begin().store(raw).open().await.unwrap();
    let proj_recovered = reopen
        .table_projection(TableProjectionHosting::new(
            protocol_name("lossy-proj"),
            TableProjectionOwner::SharedSingleCheckpoint,
            VersionedProjector { tag: 1 },
        ))
        .await
        .unwrap();
    let running_recovered = reopen.ready().await.unwrap();
    proj_recovered
        .follower()
        .catch_up(Duration::from_secs(3))
        .await
        .unwrap();

    let recovered_row = proj_recovered
        .table::<ProjectedCountersTable, _>()
        .get(&table_key(b"summary"))
        .await
        .unwrap();
    running_recovered.shutdown().await.unwrap();

    assert!(
        recovered_row.is_some(),
        "TRAP-F1-11 EVENT LOSS: TableFollower committed checkpoint past StateTableReadError::Stopped, permanently losing the event across restart!"
    );
}

/// `[TRAP-F1-12]` (`application/virtual_actors/mod.rs:537-547,604-609`):
/// Calling `VirtualActors::passivate(&key)` concurrently / back-to-back with a new call on
/// `for_key(&key)` hits `Refusal::Passivating` / `Draining` and returns terminal
/// `LocalCallError::Closed` instead of waiting for retirement and re-activating `key`!
#[bombay::test]
async fn red_witness_trap_f1_12_virtual_actor_call_racing_passivate_returns_closed() {
    let mut open = App::begin().open().await.unwrap();
    let virtuals = open
        .actor(VirtualActorsSpec::<SimplePingActor, u64>::new(
            VirtualActorPolicy::standard(),
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let key_ref = virtuals.for_key(&7);
    assert_eq!(key_ref.ping().await.unwrap(), 1);

    let mut saw_closed = false;
    for _ in 0..32 {
        let _ = virtuals.passivate(&7).unwrap();
        match key_ref.ping().await {
            Ok(_) => {}
            Err(LocalCallError::Closed) => {
                saw_closed = true;
                break;
            }
            Err(other) => panic!("unexpected virtual actor error: {other:?}"),
        }
    }

    running.shutdown().await.unwrap();
    assert!(
        !saw_closed,
        "TRAP-F1-12: VirtualActor call racing `passivate(&key)` returned terminal LocalCallError::Closed instead of re-activating!"
    );
}

/// `[TRAP-F1-16]` (`entity/runtime.rs:781-797`):
/// A panic inside entity activation (`VirtualActorFactory::create` / `hydrate`) unwinds the
/// spawned activation task before `SlotEvent::ActivationFailed` is submitted, permanently
/// wedging the key in `Activating` forever!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_16_panic_in_virtual_actor_hydrate_wedges_key_forever() {
    let panic_first = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&panic_first);

    let mut open = App::begin().open().await.unwrap();
    let virtuals = open
        .actor(VirtualActorsSpec::<SimplePingActor, u64, _>::with_factory(
            VirtualActorPolicy::standard(),
            move |_key: &u64| {
                assert!(
                    !flag.swap(false, Ordering::AcqRel),
                    "first activation panics"
                );
                SimplePingActor::default()
            },
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let key_ref = virtuals.for_key(&99);
    let first_attempt = timeout(Duration::from_millis(250), key_ref.ping()).await;
    let second_attempt = timeout(Duration::from_millis(250), key_ref.ping()).await;

    drop(running.shutdown().await);
    assert!(
        first_attempt.is_ok(),
        "TRAP-F1-16: first call hung forever when activation panicked!"
    );
    assert_eq!(
        second_attempt
            .expect("TRAP-F1-16: key remained permanently wedged in Activating on second call!")
            .expect("second call after transient builder panic should activate cleanly"),
        1
    );
}

#[derive(Clone, Default)]
struct PartitionBatchWorker;

impl PartitionBatchWorker {
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "batch partition extractor signature takes &Request"
    )]
    fn bucket(req: &u64) -> u64 {
        assert!(*req != 999, "poison partition key 999");
        *req % 4
    }
}

#[bombay::actor]
impl PartitionBatchWorker {
    #[bombay(batch = Self::bucket)]
    fn execute_batch(&mut self, batch: Batch<u64, BatchedCall<u64, u64>>) {
        for item in batch.items {
            let val = *item.request();
            item.reply(val * 2);
        }
    }
}

/// `[TRAP-F1-17]` (`application/batch_pool.rs:419,597`):
/// A panic inside `#[bombay(batch = Self::bucket)]` kills the unsupervised `Batching` root
/// actor and triggers the application's `ShutdownSignal` instead of isolating the panic to the
/// offending caller (unlike `rate_limited.rs:218`)!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_17_batch_partition_panic_kills_batcher_and_triggers_shutdown() {
    let limits = BatchLimits {
        max_items: NonZeroUsize::new(4).unwrap(),
        linger: Some(Duration::from_millis(5)),
        ..BatchLimits::standard()
    };
    let mut open = App::begin().open().await.unwrap();
    let batched = open
        .actor(PartitionBatchWorker.workers(2).batch_workers(limits))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    // Send 1 poison request (key 999) whose partition fn panics.
    let _poison = AssertUnwindSafe(batched.execute_batch(999))
        .catch_unwind()
        .await;
    sleep(Duration::from_millis(30)).await;

    let shutdown_triggered = running.shutdown_signal().is_triggered();
    let normal_after = batched.execute_batch(21).await;

    drop(running.shutdown().await);
    assert!(
        !shutdown_triggered,
        "TRAP-F1-17: batch partition panic triggered global ShutdownSignal!"
    );
    assert_eq!(
        normal_after.expect("TRAP-F1-17: batcher died permanently after 1 partition panic!"),
        42
    );
}

#[derive(Clone)]
struct SharedSnapshotBackend {
    inner: Arc<InMemorySnapshotStore<CounterTotal, Version>>,
}

impl SharedSnapshotBackend {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemorySnapshotStore::new()),
        }
    }
}

impl SnapshotStore<CounterTotal, Version> for SharedSnapshotBackend {
    type Error = <InMemorySnapshotStore<CounterTotal, Version> as SnapshotStore<
        CounterTotal,
        Version,
    >>::Error;

    fn hydrate(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
    ) -> impl Future<Output = Result<Hydrated<CounterTotal, Version>, Self::Error>> + Send {
        self.inner.hydrate(id, schema_version)
    }

    fn commit(
        &self,
        id: &impl Id,
        schema_version: NonZeroU32,
        position: Version,
        state: &CounterTotal,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.inner.commit(id, schema_version, position, state)
    }
}

/// `[TRAP-F1-32]` (`durable/replay.rs:313`):
/// `expected_head.is_none_or(|head| snap_version <= head)` evaluates to `true` when
/// `expected_head == None` (an empty stream with zero events!), restoring a stale/orphan
/// snapshot onto a pristine empty stream!
#[bombay::test]
async fn red_witness_trap_f1_32_snapshot_restored_onto_empty_stream() {
    let event_store = Store::new(InMemoryStore::new());
    let snap_store = SharedSnapshotBackend::new();

    // Seed a snapshot at Version(5) in `snap_store` by writing 5 events on a throwaway
    // event store that shares `snap_store`, while `event_store` remains 100% empty!
    let throwaway_events = Store::new(InMemoryStore::new());
    {
        let mut seed_app = App::begin().store(throwaway_events).open().await.unwrap();
        let seeded = seed_app
            .entity(
                ShardedCounter
                    .hosting()
                    .snapshot_every_with(NonZeroU64::MIN, snap_store.clone()),
            )
            .await
            .unwrap();
        let seed_running = seed_app.ready().await.unwrap();
        for _ in 0..5 {
            seeded.get("ghost").handle(ApplyDelta(100)).await.unwrap();
        }
        seed_running.shutdown().await.unwrap();
    }

    // Now open `event_store` (which has ZERO events for `"ghost"`!) with `snap_store`:
    let mut open = App::begin().store(event_store).open().await.unwrap();
    let entities = open
        .entity(
            ShardedCounter
                .hosting()
                .snapshot_every_with(NonZeroU64::MIN, snap_store),
        )
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let head_version = entities.get("ghost").version().await.unwrap();
    let read_state = entities.get("ghost").read().await.unwrap();
    running.shutdown().await.unwrap();

    assert_eq!(head_version, None);
    assert_eq!(
        read_state.version, None,
        "TRAP-F1-32: empty stream (head == None) restored orphan snapshot at {:?} with state {:?}!",
        read_state.version, read_state.state
    );
}

#[derive(Default)]
struct CrashableVirtualCounter {
    hits: u64,
}

#[bombay::actor]
impl CrashableVirtualCounter {
    fn trigger_crash(&mut self) {
        panic!("deliberate activation 1 crash");
    }

    const fn record_hit(&mut self) -> u64 {
        self.hits += 1;
        self.hits
    }
}

/// `[TRAP-F1-36]` (`entity/bombay.rs:480-485`):
/// `InstalledEntityFamily::spawn_resident_watcher` calls `entities.passivate(watch.watch_id.get())`
/// keyed ONLY by Entity ID (without checking `ActivationId`). When Activation 1 crashes or ends
/// (`watch.retiring == false`) and a caller re-activates the key as Activation 2 before
/// Activation 1's detached watcher task polls line 484, the stale watcher passivates and evicts
/// healthy successor Activation 2!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_36_stale_resident_watcher_passivates_successor_activation_by_id() {
    let mut open = App::begin().open().await.unwrap();
    let virtuals = open
        .actor(VirtualActorsSpec::<CrashableVirtualCounter, u64>::new(
            VirtualActorPolicy::standard(),
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let mut evicted_successor = false;
    for key in 0..256_u64 {
        let handle = virtuals.for_key(&key);
        drop(handle.trigger_crash().await);
        // Immediately activate successor Activation 2 and set `hits = 1`.
        let Ok(first) = handle.record_hit().await else {
            evicted_successor = true;
            break;
        };
        assert_eq!(first, 1);
        // Let Activation 1's detached watcher task run line 484 (`entities.passivate(&key)`).
        yield_now().await;
        sleep(Duration::from_millis(1)).await;
        let Ok(second) = handle.record_hit().await else {
            evicted_successor = true;
            break;
        };
        if second != 2 {
            // Successor Activation 2 was evicted by Activation 1's stale watcher and reset to 1!
            evicted_successor = true;
            break;
        }
    }

    drop(running.shutdown().await);
    assert!(
        !evicted_successor,
        "TRAP-F1-36: Activation 1's stale resident watcher passivated successor Activation 2 by Entity ID instead of ActivationId!"
    );
}

/// `[TRAP-F1-37]` (`local/ingress.rs:60`):
/// `ResidentActivity::deadline` computes `self.epoch + Duration::from_nanos(nanos) + idle_after`
/// with unchecked `Instant` addition inside `InstalledEntityFamily::spawn_resident_watcher`,
/// panicking immediately inside the detached watcher task when `idle_passivate_after` is
/// configured to `Duration::MAX`!
#[test]
fn red_witness_trap_f1_37_idle_passivate_after_duration_max_panics() {
    let ingress_panicked = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ingress_panicked);
    let test_thread = thread::current().id();
    let prev_hook = Arc::new(take_hook());
    let forward_hook = Arc::clone(&prev_hook);
    set_hook(Box::new(move |info| {
        if thread::current().id() == test_thread {
            flag.store(true, Ordering::Release);
        }
        forward_hook(info);
    }));

    let outcome = catch_unwind(|| {
        run_test(async {
            let mut open = App::begin()
                .store(InMemoryStore::new())
                .open()
                .await
                .unwrap();
            let vaults = open
                .durable_state(
                    DurableStateHosting::<VaultBalance>::new().idle_passivate_after(Duration::MAX),
                )
                .await
                .unwrap();
            let running = open.ready().await.unwrap();
            let key = VaultKey {
                group_id: 1,
                slot: 0,
            };
            assert_eq!(vaults.get(key).ask(AddUnits(1)).await.unwrap(), 1);
            for _ in 0..8 {
                yield_now().await;
            }
            running.shutdown().await.unwrap();
        });
    });

    drop(take_hook());
    let restore = Arc::clone(&prev_hook);
    set_hook(Box::new(move |info| restore(info)));

    assert!(
        outcome.is_ok() && !ingress_panicked.load(Ordering::Acquire),
        "TRAP-F1-37: idle_passivate_after(Duration::MAX) panicked in spawn_resident_watcher due to unchecked Instant + Duration overflow!"
    );
}

#[derive(Default)]
struct PipedVirtualWorker {
    finished: u64,
}

#[bombay::actor]
impl PipedVirtualWorker {
    fn slow_compute(&mut self, value: u64, reply: ReplyHandle<u64>) -> ActorAnswer<Self> {
        Answer::pipe(
            NonZeroUsize::MIN,
            async move {
                sleep(Duration::from_millis(90)).await;
                value + 1
            },
            move |actor: &mut Self, outcome| {
                outcome.ok().map(|computed| {
                    actor.finished += 1;
                    reply.stage(computed)
                })
            },
        )
    }
}

/// `[TRAP-F1-38]` (`entity/bombay.rs:475-490`, `local/ingress.rs:167`):
/// `EntityIngress` drops `InFlightWorkGuard` as soon as synchronous `transition` returns a
/// piped `ActorAnswer`, so `act.has_in_flight_work()` reports `false` while `ReplyHandle::pipe`
/// is actively running and `spawn_resident_watcher` passivates and kills the virtual actor mid-call!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_38_idle_watcher_passivates_virtual_actor_mid_piped_reply() {
    let mut open = App::begin().open().await.unwrap();
    let virtuals = open
        .actor(VirtualActorsSpec::<PipedVirtualWorker, u64>::new(
            VirtualActorPolicy::standard().idle_passivate_after(Duration::from_millis(35)),
        ))
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let answer = virtuals.for_key(&1).slow_compute(41).await;
    running.shutdown().await.unwrap();

    assert_eq!(
        answer.expect("TRAP-F1-38: idle watcher killed VirtualActor mid-flight while ReplyHandle::pipe was still running!"),
        42
    );
}

#[derive(Clone)]
struct GatedSinkActor {
    gate: Arc<Notify>,
    first_started: Arc<Notify>,
    received: Arc<AtomicUsize>,
}

#[bombay::actor]
impl GatedSinkActor {
    async fn block_once(&self) {
        self.first_started.notify_one();
        self.gate.notified().await;
    }

    fn record_unit(&mut self) {
        self.received.fetch_add(1, Ordering::AcqRel);
    }
}

/// `[TRAP-F1-43]` (`application/rate_limited.rs:306`):
/// When `RateLimited` has plenty of tokens available and the wrapped target actor's bounded
/// 1-slot mailbox is full, `calls::try_tell` returns `Ok(())` and then `AdmittedRequest` executes
/// `drop(target.try_submit(submission))`, silently dropping messages that were reported accepted!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_43_rate_limited_try_tell_silently_drops_when_target_full() {
    let gate = Arc::new(Notify::new());
    let first_started = Arc::new(Notify::new());
    let received = Arc::new(AtomicUsize::new(0));

    let mut open = App::begin()
        .mailbox_capacity(MailboxCapacity::new(1).unwrap())
        .open()
        .await
        .unwrap();
    // Register limiter with abundant burst tokens while target has mailbox capacity 1:
    let policy =
        RatePolicy::new(NonZeroU32::new(10_000).unwrap(), Duration::from_millis(1)).unwrap();
    let sink = open
        .actor(
            GatedSinkActor {
                gate: Arc::clone(&gate),
                first_started: Arc::clone(&first_started),
                received: Arc::clone(&received),
            }
            .rate_limited_by(policy, |_| 0_u8),
        )
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    let sink_blocker = sink.clone();
    let blocker = tokio::spawn(async move { sink_blocker.block_once().await });
    first_started.notified().await;

    // Now `GatedSinkActor` is mid-turn and its mailbox has capacity 1.
    // Send 8 fire-and-forget attempts via `try_tell`:
    let mut accepted_ok = 0_usize;
    for _ in 0..8 {
        if calls::try_tell(&sink).record_unit().is_ok() {
            accepted_ok += 1;
        }
        sleep(Duration::from_millis(2)).await;
    }

    gate.notify_waiters();
    blocker.await.unwrap().unwrap();
    sleep(Duration::from_millis(30)).await;

    let delivered = received.load(Ordering::Acquire);
    running.shutdown().await.unwrap();

    assert_eq!(
        delivered, accepted_ok,
        "TRAP-F1-43 SILENT MESSAGE LOSS: RateLimited try_tell returned Ok(()) {accepted_ok} times, yet only {delivered} messages reached target (rest silently dropped on full target mailbox)!"
    );
}

struct DropReplyRequest(Reply<u64>);

struct ReplyDroppingBehavior;

impl BehaviorBase for ReplyDroppingBehavior {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for ReplyDroppingBehavior {
    type Protocol = MessageProtocol<MailAddr, DropReplyRequest>;
    type Event = User<MailAddr, DropReplyRequest>;
    type Sends = InterpreterRequests<ReplyToCaller<u64>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        // Deliberately drop `Reply<u64>` without calling `.respond(...)` or `.decline()`!
        drop(event.message.0);
        Ok(Actions::cont())
    }
}

/// `[TRAP-F1-44]` (`local/reply.rs:21-26`):
/// When a raw `Behavior` drops a correlated `Reply<T>` token without calling `respond` or
/// `decline`, `Reply` has no `Drop` guard to decline the `AffineObservation`, hanging
/// `running.call_to(...)` forever!
#[bombay::test]
async fn red_witness_trap_f1_44_dropped_raw_reply_token_hangs_caller_forever() {
    let open = App::begin().open().await.unwrap();
    let mut running = open.ready().await.unwrap();
    let endpoint = running
        .launch(StopOnShutdown::new(ReplyDroppingBehavior))
        .await
        .unwrap();

    let recipient = endpoint.established_recipient();
    let call_outcome = timeout(
        Duration::from_millis(150),
        running.call_to(&recipient, DropReplyRequest),
    )
    .await;

    running.shutdown().await.unwrap();
    let completed = call_outcome
        .expect("TRAP-F1-44 HANG: dropping raw local::Reply token hung running.call_to() forever!");
    assert!(matches!(completed, Err(CallError::Declined)));
}

#[derive(Clone)]
struct BusyPoolWorker {
    gate: watch::Receiver<bool>,
    entered: mpsc::Sender<()>,
}

#[bombay::actor]
impl BusyPoolWorker {
    async fn work(&self, x: u64) -> u64 {
        let _entered = self.entered.try_send(());
        let mut rx = self.gate.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
        x + 1
    }
}

struct DelegatingFrontActor {
    pool: ActorRef<BusyPoolWorker>,
}

#[bombay::actor]
impl DelegatingFrontActor {
    fn delegate(&mut self, x: u64, reply: ReplyHandle<u64>) -> Answer {
        calls::forward(&self.pool).work(x, reply)
    }
}

/// `[TRAP-F1-45]` (`application/actor.rs:674-682`):
/// `LocalClient::deliver_with_reply` (`calls::forward`) creates `(refusal, _unobserved) = correlate()`
/// and drops `routed.submit(submission).await`, discarding `is_overloaded()` refusal from a
/// shedding pool and collapsing it into `LocalCallError::Unanswered`!
#[bombay::test(worker_threads = 2)]
async fn red_witness_trap_f1_45_calls_forward_discards_target_overload_into_unanswered() {
    let (gate_tx, gate_rx) = watch::channel(false);
    let (entered_tx, mut entered_rx) = mpsc::channel(8);

    let mut open = App::begin()
        .mailbox_capacity(MailboxCapacity::new(1).unwrap())
        .open()
        .await
        .unwrap();
    let pool_worker = BusyPoolWorker {
        gate: gate_rx,
        entered: entered_tx,
    };
    let pool = open
        .actor(pool_worker.workers(1).backlog(1).shed_on_full())
        .await
        .unwrap();
    let front = open
        .actor(DelegatingFrontActor { pool: pool.clone() })
        .await
        .unwrap();
    let running = open.ready().await.unwrap();

    // Occupy the 1 worker and fill the pool's 1-slot backlog so the next submission sheds!
    let p_hold1 = pool.clone();
    let h1 = tokio::spawn(async move { p_hold1.work(1).await });
    entered_rx.recv().await.unwrap();
    let p_hold2 = pool.clone();
    let h2 = tokio::spawn(async move { p_hold2.work(2).await });
    sleep(Duration::from_millis(20)).await;

    // Direct call to `pool` proves it sheds with an overload refusal (`is_overloaded() == true`):
    let direct_shed = pool.work(3).await;
    assert!(
        matches!(&direct_shed, Err(err) if err.is_overloaded()),
        "expected direct pool overload refusal, got {direct_shed:?}"
    );

    // Forwarding via `calls::forward(&self.pool)` must preserve overload refusal instead of erasing to `Unanswered`!
    let delegated = front.delegate(4).await;

    let _released = gate_tx.send(true);
    drop(h1.await);
    drop(h2.await);
    running.shutdown().await.unwrap();

    assert!(
        matches!(&delegated, Err(err) if err.is_overloaded()),
        "TRAP-F1-45 REFUSAL ERASURE: calls::forward erased target shed_on_full refusal into {delegated:?}!"
    );
}

enum RejectedSendTrigger {
    Emit,
    Flush(Arc<Notify>),
}

struct RejectedSendBehavior {
    dead_target: EstablishedRecipient<MessageProtocol<MailAddr, Arc<u64>>>,
    marker: Arc<u64>,
}

impl BehaviorBase for RejectedSendBehavior {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl Behavior for RejectedSendBehavior {
    type Protocol = MessageProtocol<MailAddr, RejectedSendTrigger>;
    type Event = User<MailAddr, RejectedSendTrigger>;
    type Sends = Vec<EstablishedDelivery<MessageProtocol<MailAddr, Arc<u64>>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event.message {
            RejectedSendTrigger::Emit => {
                let delivery = self.dead_target.clone().deliver(Arc::clone(&self.marker));
                Ok(Actions::send(delivery))
            }
            RejectedSendTrigger::Flush(done) => {
                done.notify_one();
                Ok(Actions::cont())
            }
        }
    }
}

/// `[TRAP-F2-18]` (`crates/bombay-engine/src/driver.rs:568-571`):
/// When a long-lived actor emits ordinary sends to a closed/full recipient, `Driver::offer_source`
/// pushes `SettlementTurn::Retained(settlement)` into `self.settlements` and NEVER releases it
/// for the entire lifetime of the actor, retaining every rejected payload in RAM forever!
#[bombay::test]
async fn red_witness_trap_f2_18_driver_retains_rejected_ordinary_sends_forever() {
    let open = App::begin().open().await.unwrap();
    let mut running = open.ready().await.unwrap();

    // Create an external mailbox, take its `EstablishedRecipient`, and immediately drop it so it is closed!
    let dead_inbox = running
        .external::<MessageProtocol<MailAddr, Arc<u64>>>()
        .unwrap();
    let dead_target = dead_inbox.recipient();
    drop(dead_inbox);

    let marker = Arc::new(0xdead_beef_u64);
    let actor = running
        .launch(StopOnShutdown::new(RejectedSendBehavior {
            dead_target,
            marker: Arc::clone(&marker),
        }))
        .await
        .unwrap();

    let caller = running
        .external::<MessageProtocol<MailAddr, Never>>()
        .unwrap();
    let target = actor.established_recipient();
    for _ in 0..1_500 {
        caller
            .send(&target, RejectedSendTrigger::Emit)
            .await
            .unwrap();
    }
    let flushed = Arc::new(Notify::new());
    caller
        .send(&target, RejectedSendTrigger::Flush(Arc::clone(&flushed)))
        .await
        .unwrap();
    within(flushed.notified()).await;
    yield_now().await;

    let live_refs = Arc::strong_count(&marker);
    drop(running.shutdown().await);

    // Only `marker` (in test) + `self.marker` (in actor) should exist (`<= 2`), NOT 1,502!
    assert!(
        live_refs <= 4,
        "TRAP-F2-18 DRIVER LEAK: Driver::settlements retained {live_refs} Arc clones across 1,500 settled rejected sends!"
    );
}
