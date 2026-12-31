//! Where each shard is served, and this node's right to serve the ones it holds.

use core::num::NonZeroU64;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;

use mnesis_store::StreamKey;
use mnesis_store::table::{ExpectedEntry, ExpiryTick, TableBatch, TableBatchBuildError, TableKey};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::time::{Instant, timeout};

use super::super::error_cause::SharedError;
use super::super::state_table::{RoutedBatch, TableRoute};
use super::forward::ShardDispatch;
use super::lease_rows::LeaseKeys;
use super::roster::ShardRoster;
use super::{ShardOwner, ShardRefusal};
use crate::domain::placement::{MemberId, ShardCount, ShardId, ShardSeat, shard_for_key};
use crate::local::snapshot::SnapshotReader;
use crate::ports::identity::ProtocolName;

/// The turns one shard may have in progress. Taking all of them waits for the last.
pub(super) const SHARD_TURNS: u32 = 1 << 20;

/// One shard whose lease this node holds.
#[derive(Clone, Debug)]
pub(super) struct HeldShard {
    pub(super) keys: LeaseKeys,
    /// The revision that names this tenure.
    pub(super) fence: NonZeroU64,
    /// Until when no other node can have claimed the shard.
    pub(super) serves_until: Instant,
    /// The same on the store's clock, by which the lease expires. `None` when the store
    /// read no clock at the claim or renewal.
    pub(super) serves_until_tick: Option<ExpiryTick>,
    /// Closed when the shard is handed off.
    pub(super) turns: Arc<Semaphore>,
}

/// What this node knows about the shards of one group.
#[derive(Debug)]
pub(crate) struct ShardRouteTable {
    pub(super) roster: ShardRoster,
    pub(super) held: BTreeMap<ShardId, HeldShard>,
}

/// Where the commands for one shard go.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum ShardLocation {
    Here,
    Elsewhere(ShardOwner),
    /// No node is assigned to the shard.
    Unassigned,
}

enum ShardStanding {
    Held(ShardGuard),
    /// Assigned to this node, or to none, and not yet held.
    Awaited,
    Elsewhere(ShardOwner),
}

/// Reads the routes of one group and admits turns on the shards held here.
#[derive(Clone)]
pub(crate) struct ShardClerk {
    pub(super) group: ProtocolName,
    pub(super) member: MemberId,
    pub(super) shards: ShardCount,
    pub(super) patience: Duration,
    pub(super) routes: SnapshotReader<ShardRouteTable>,
    /// Latest roster scan sequence whose read has completed and been published to `routes`.
    pub(super) published: watch::Receiver<u64>,
    /// Monotonic counter incremented right before each worker roster scan begins.
    pub(super) roster_reads_started: Arc<AtomicU64>,
    pub(super) leases: TableRoute,
    pub(super) nudged: Arc<Notify>,
    pub(super) outbound: Option<mpsc::Sender<ShardDispatch>>,
}

/// The right to run one turn on a shard. While it lives, a handoff of the shard waits.
pub(crate) struct ShardGuard {
    shard: ShardId,
    fence: NonZeroU64,
    fence_key: TableKey,
    serves_until: Instant,
    serves_until_tick: Option<ExpiryTick>,
    leases: TableRoute,
    turn: OwnedSemaphorePermit,
}

impl ShardGuard {
    pub(crate) const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Names the tenure. What was read under another one may be stale.
    pub(crate) const fn fence(&self) -> NonZeroU64 {
        self.fence
    }

    /// The precondition that makes a commit fail once another node claimed the shard.
    pub(crate) fn precondition(&self) -> Result<RoutedBatch, TableBatchBuildError> {
        let mut batch = TableBatch::builder();
        batch.expect(self.fence_key.clone(), ExpectedEntry::Revision(self.fence));
        Ok(RoutedBatch {
            route: self.leases.clone(),
            batch: batch.build()?,
        })
    }

    /// Whether the refusal of `table` means that the shard moved.
    pub(crate) fn guards(&self, table: &StreamKey) -> bool {
        self.leases.table() == table
    }

    /// Check that no other node had claimed the shard when this call was made.
    ///
    /// The store lets a lease expire on its own clock, which may jump ahead of this node's.
    /// So within the lease window the store's clock is read as well, which reads no row:
    /// only a window that stands on both clocks spares the store the question.
    pub(crate) async fn confirm(&self) -> Result<(), ShardRefusal> {
        let shard = self.shard;
        let unconfirmed = |cause| ShardRefusal::Unconfirmed { shard, cause };
        if !self.turn.semaphore().is_closed() && Instant::now() < self.serves_until {
            let now = self.leases.current_store_tick().await;
            let now = now.map_err(SharedError::new).map_err(unconfirmed)?;
            let within_store = match (self.serves_until_tick, now) {
                (Some(until), Some(now)) => now < until,
                // A store without a clock of its own leaves only this node's.
                (None, None) => true,
                (Some(_), None) | (None, Some(_)) => false,
            };
            if within_store {
                return Ok(());
            }
        }
        let stored = self.leases.get(&self.fence_key).await;
        let stored = stored.map_err(SharedError::new).map_err(unconfirmed)?;
        if stored.is_some_and(|entry| entry.revision == self.fence) {
            Ok(())
        } else {
            Err(ShardRefusal::Moved { shard })
        }
    }
}

impl ShardClerk {
    pub(crate) const fn group(&self) -> &ProtocolName {
        &self.group
    }

    pub(crate) fn shard_of(&self, key: &[u8]) -> ShardId {
        shard_for_key(key, self.shards)
    }

    pub(crate) const fn outbound(&self) -> Option<&mpsc::Sender<ShardDispatch>> {
        self.outbound.as_ref()
    }

    /// Whether frames authenticated as sent by `sender` come from a member of the group.
    #[cfg_attr(
        not(feature = "remote"),
        allow(
            dead_code,
            reason = "only a node with a transport is reached by others"
        )
    )]
    pub(super) fn has_member(&self, sender: &str) -> bool {
        self.routes.with(|table| {
            table
                .roster
                .members
                .values()
                .any(|member| member.sends_as(sender))
        })
    }

    pub(crate) fn location(&self, shard: ShardId) -> ShardLocation {
        self.routes.with(|table| {
            if table.held.contains_key(&shard) {
                return ShardLocation::Here;
            }
            match table.roster.seats.seat(shard).designated() {
                None => ShardLocation::Unassigned,
                Some(member) if member == self.member => ShardLocation::Here,
                Some(member) => table
                    .roster
                    .members
                    .get(&member)
                    .cloned()
                    .map_or(ShardLocation::Unassigned, ShardLocation::Elsewhere),
            }
        })
    }

    /// Admit one turn on `shard`, waiting a bounded time for a shard that is on its way.
    pub(crate) async fn admit(&self, shard: ShardId) -> Result<ShardGuard, ShardRefusal> {
        let mut published = self.published.clone();
        let waited = timeout(self.patience, async {
            loop {
                published.borrow_and_update();
                match self.standing(shard) {
                    ShardStanding::Held(guard) => return Ok(guard),
                    ShardStanding::Elsewhere(owner) => {
                        return Err(ShardRefusal::NotOwned {
                            shard,
                            owner: Some(owner),
                        });
                    }
                    ShardStanding::Awaited => {}
                }
                if published.changed().await.is_err() {
                    return Err(ShardRefusal::Stopped { shard });
                }
            }
        })
        .await;
        waited.unwrap_or(Err(ShardRefusal::NotOwned { shard, owner: None }))
    }

    fn standing(&self, shard: ShardId) -> ShardStanding {
        let admitted = self.routes.with(|table| {
            let held = table.held.get(&shard)?;
            // A closed semaphore means that the shard is being handed off.
            let turn = Arc::clone(&held.turns).try_acquire_owned().ok()?;
            Some(ShardGuard {
                shard,
                fence: held.fence,
                fence_key: held.keys.fence().clone(),
                serves_until: held.serves_until,
                serves_until_tick: held.serves_until_tick,
                leases: self.leases.clone(),
                turn,
            })
        });
        if let Some(guard) = admitted {
            return ShardStanding::Held(guard);
        }
        self.routes
            .with(|table| match table.roster.seats.seat(shard) {
                ShardSeat::Active(owner) | ShardSeat::Handoff { to: owner, .. }
                    if owner != self.member =>
                {
                    table
                        .roster
                        .members
                        .get(&owner)
                        .cloned()
                        .map_or(ShardStanding::Awaited, ShardStanding::Elsewhere)
                }
                ShardSeat::Vacant | ShardSeat::Active(_) | ShardSeat::Handoff { .. } => {
                    ShardStanding::Awaited
                }
            })
    }

    /// Wait until this node has read who serves the shards, as long as a command would wait
    /// for one. A node that has not by then finds out later.
    pub(super) async fn informed(&self) {
        let mut published = self.published.clone();
        let _read_or_not = timeout(self.patience, async {
            loop {
                published.borrow_and_update();
                let read = self.routes.with(|table| !table.roster.members.is_empty());
                if read || published.changed().await.is_err() {
                    return;
                }
            }
        })
        .await;
    }

    /// Ask this node's worker to look at the group again now.
    pub(crate) fn nudge(&self) {
        self.nudged.notify_one();
    }

    /// Look at the group again and wait a bounded time until a roster scan that started
    /// after this call has been published.
    pub(crate) async fn refreshed(&self) {
        let mut published = self.published.clone();
        let target = self.roster_reads_started.load(Ordering::Acquire) + 1;
        self.nudge();
        // Without a publication the caller goes on with the routes it has.
        let _published_or_not = timeout(self.patience, async {
            while *published.borrow_and_update() < target {
                if published.changed().await.is_err() {
                    return;
                }
            }
        })
        .await;
    }
}
