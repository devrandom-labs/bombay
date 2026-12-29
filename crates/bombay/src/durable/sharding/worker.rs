//! Keeps one node in its shard group: holds its shards' leases, and assigns the shards of
//! the whole group while it holds the assigner's lease.

use core::future::Future;
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::Pin;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures_util::FutureExt;
use futures_util::future::join_all;
use mnesis_store::bytes::Bytes;
use mnesis_store::table::{
    CommittedBatch, EntryExpiry, ExpectedEntry, ExpiryTick, ScanLimit, TableBatch,
    TableBatchBuilder, TableEntry, TableKey, TableRange, TableRejection,
};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tokio::time::{Instant, sleep, timeout};

use super::super::follow::{Setback, store_backoff};
use super::super::job::PlanStop;
use super::super::projection::push_framed;
use super::super::projection::worker::{FollowEnd, ProjectionFailure};
use super::super::retry::Backoff;
use super::super::state_table::{StateTableError, StateTableReadError, TableRoute};
use super::clerk::{HeldShard, SHARD_TURNS, ShardRouteTable};
use super::forward::{ShardDispatch, poke_frame};
use super::lease_rows::{HeldTerm, LeaseKeys, claim_lease, release_lease, renew_lease};
use super::roster::{RosterError, ShardRoster, decode_member, encode_member};
use super::{ShardOwner, ShardTables};
use crate::domain::durable::KeyBudget;
use crate::domain::placement::{LeaseTerm, MemberId, ShardCount, ShardId, ShardSeat};
use crate::local::snapshot::SnapshotWriter;
use crate::ports::identity::ProtocolName;

/// How long a stopping node tries to hand its shards back. After that they expire.
const LEAVE_WITHIN: Duration = Duration::from_secs(2);

/// Rows a claim or renewal touches per shard.
const KEYS_PER_LEASE: usize = 2;

impl From<RosterError> for Setback {
    fn from(error: RosterError) -> Self {
        Self::Failed(ProjectionFailure::store(error))
    }
}

/// The parts of a [`ShardWorker`] that do not change while it runs.
pub(super) struct GroupSeat {
    pub(super) owner: ShardOwner,
    pub(super) group: ProtocolName,
    pub(super) term: LeaseTerm,
    pub(super) shards: ShardCount,
    pub(super) tables: ShardTables,
    pub(super) budget: KeyBudget,
}

/// Ways the worker talks to the rest of the node.
pub(super) struct GroupWiring {
    pub(super) routes: SnapshotWriter<ShardRouteTable>,
    pub(super) published: watch::Sender<u64>,
    pub(super) roster_reads_started: Arc<AtomicU64>,
    pub(super) nudged: Arc<Notify>,
    pub(super) outbound: Option<mpsc::Sender<ShardDispatch>>,
}

pub(crate) struct ShardWorker {
    seat: GroupSeat,
    wiring: GroupWiring,
    rows: GroupRows,
    roster: ShardRoster,
    latest_roster_ticket: u64,
    held: BTreeMap<ShardId, HeldShard>,
    /// Shards this node stopped serving whose leases the store has not taken back yet.
    leaving: BTreeMap<ShardId, HeldShard>,
    /// The fence of the assigner's lease, while this node holds it.
    assigner: Option<NonZeroU64>,
    /// The revision of each member's row in the last round that saw it.
    heartbeats: BTreeMap<MemberId, NonZeroU64>,
    backoff: Backoff,
}

/// The keys and values this node writes.
struct GroupRows {
    /// The framed group name every key of the group starts with.
    prefix: Vec<u8>,
    member: TableKey,
    /// What this node writes as holder of a lease.
    holder: Bytes,
    heartbeat: Bytes,
    assigner: LeaseKeys,
    roster: TableKey,
    page: ScanLimit,
    /// Leases per batch.
    leases_per_batch: NonZeroUsize,
}

/// Why the rows of a group cannot be addressed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ShardGroupError {
    #[error("the shard group name is too long for a table key")]
    Key(#[from] mnesis_store::table::TableKeyError),
    #[error("the store allows no page of rows")]
    Page(#[from] mnesis_store::table::ScanLimitError),
    #[error(transparent)]
    Roster(#[from] RosterRowError),
}

/// This node's own row could not be encoded.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub(crate) struct RosterRowError(#[from] RosterError);

impl GroupRows {
    fn new(seat: &GroupSeat) -> Result<Self, ShardGroupError> {
        let mut prefix = Vec::new();
        push_framed(&mut prefix, seat.group.as_str().as_bytes());
        let id = *seat.owner.member().as_bytes();
        let mut member = prefix.clone();
        member.extend_from_slice(&id);
        // The assigner's lease rows start with 0 or 1, so 2 is free for the roster.
        let mut roster = vec![2];
        roster.extend_from_slice(&prefix);
        let budget = seat.budget.get();
        Ok(Self {
            member: TableKey::try_from_slice(&member)?,
            holder: Bytes::copy_from_slice(&id),
            heartbeat: encode_member(&seat.owner).map_err(RosterRowError)?,
            assigner: LeaseKeys::new(&prefix)?,
            roster: TableKey::try_from_slice(&roster)?,
            page: ScanLimit::new(budget.get())?,
            leases_per_batch: NonZeroUsize::new(budget.get() / KEYS_PER_LEASE)
                .unwrap_or(NonZeroUsize::MIN),
            prefix,
        })
    }

    fn shard(&self, shard: ShardId) -> Result<LeaseKeys, Setback> {
        let mut lease = self.prefix.clone();
        lease.extend_from_slice(&shard.get().to_be_bytes());
        LeaseKeys::new(&lease).map_err(|error| ProjectionFailure::read_side(error).into())
    }

    /// The shard whose lease row of one kind has `key`, all of which start with `prefix`.
    fn shard_at(count: ShardCount, prefix: &[u8], key: &TableKey) -> Option<ShardId> {
        let number = key.as_bytes().strip_prefix(prefix)?;
        count.shard(u16::from_be_bytes(number.try_into().ok()?))
    }
}

/// What a commit of lease rows came to.
enum LeaseWrite {
    Committed(CommittedBatch),
    Refused(TableRejection),
}

/// Judge a failed read of the group's rows. A read changes nothing, so the worker repeats it
/// whatever the store's reason was: a node whose worker ended would serve no shard again.
fn unread(error: StateTableReadError) -> Setback {
    match error {
        StateTableReadError::Rejected(cause) => ProjectionFailure::read_side(cause).into(),
        StateTableReadError::NotApplied(_)
        | StateTableReadError::Store(_)
        | StateTableReadError::Stopped => Setback::Refused,
    }
}

async fn commit(table: &TableRoute, batch: TableBatchBuilder) -> Result<LeaseWrite, Setback> {
    let batch: TableBatch = batch.build().map_err(PlanStop::Unbuildable)?;
    match table.commit(batch).await {
        Ok(committed) => Ok(LeaseWrite::Committed(committed)),
        Err(StateTableError::Rejected(refused @ TableRejection::Conflict { .. })) => {
            Ok(LeaseWrite::Refused(refused))
        }
        Err(StateTableError::Rejected(rejection)) => Err(PlanStop::Rejected(rejection).into()),
        // Every write here may be repeated, also after it was applied.
        Err(StateTableError::NotApplied(_) | StateTableError::Uncertain(_)) => {
            Err(Setback::Refused)
        }
        Err(StateTableError::Stopped) => Err(PlanStop::Stopped.into()),
    }
}

impl ShardWorker {
    pub(super) fn new(seat: GroupSeat, wiring: GroupWiring) -> Result<Self, ShardGroupError> {
        Ok(Self {
            rows: GroupRows::new(&seat)?,
            roster: ShardRoster::vacant(seat.shards),
            latest_roster_ticket: 0,
            seat,
            wiring,
            held: BTreeMap::new(),
            leaving: BTreeMap::new(),
            assigner: None,
            heartbeats: BTreeMap::new(),
            backoff: store_backoff(),
        })
    }

    /// Stay in the group until `stop` completes, then leave it.
    pub(crate) async fn run<Stop: Future<Output = ()> + Send>(
        self,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        AssertUnwindSafe(self.run_until(stop))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(ProjectionFailure::worker_panicked(&*payload)))
    }

    async fn run_until<Stop: Future<Output = ()> + Send>(
        mut self,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, ProjectionFailure> {
        let nudged = Arc::clone(&self.wiring.nudged);
        loop {
            // A round may be dropped anywhere: what it wrote is conditioned on the leases,
            // and what it had not published yet expires.
            let round = tokio::select! {
                biased;
                () = stop.as_mut() => None,
                round = self.round() => Some(round),
            };
            let wait = match round {
                None => break,
                Some(Ok(())) => {
                    self.backoff.succeeded();
                    self.seat.term.renew_every()
                }
                Some(Err(Setback::Conflict | Setback::Refused)) => {
                    self.backoff.failed().min(self.seat.term.renew_every())
                }
                Some(Err(Setback::Failed(failure))) => {
                    self.stop_serving();
                    return Err(failure);
                }
            };
            tokio::select! {
                biased;
                () = stop.as_mut() => break,
                () = nudged.notified() => {}
                () = sleep(wait) => {}
            }
        }
        // Leaving only shortens the wait of the next owner.
        let _left_or_expires = timeout(LEAVE_WITHIN, self.leave()).await;
        self.stop_serving();
        Ok(FollowEnd::StopRequested)
    }

    /// Renew what this node holds, then follow the assignment.
    async fn round(&mut self) -> Result<(), Setback> {
        self.renew().await?;
        // The renewed leases serve at once. The roster is still the last round's, so a
        // caller waiting to hear of this round is told only once the round has read it.
        self.publish_routes();
        self.beat().await?;
        let read_ticket = self
            .wiring
            .roster_reads_started
            .fetch_add(1, Ordering::AcqRel)
            + 1;
        self.assign().await?;
        self.read_roster().await?;
        self.latest_roster_ticket = read_ticket;
        self.hand_off().await?;
        self.claim_designated().await?;
        self.publish();
        Ok(())
    }

    /// Let commands read what this node holds now, without telling those that wait for a
    /// publication.
    fn publish_routes(&self) {
        self.wiring.routes.publish(ShardRouteTable {
            roster: self.roster.clone(),
            held: self.held.clone(),
        });
    }

    fn publish(&self) {
        self.publish_routes();
        self.wiring
            .published
            .send_replace(self.latest_roster_ticket);
    }

    fn stop_serving(&mut self) {
        for shard in self.held.values() {
            shard.turns.close();
        }
        self.held.clear();
        self.publish();
    }

    fn held_term(&self, fence: NonZeroU64) -> HeldTerm<'_> {
        HeldTerm {
            holder: &self.rows.holder,
            fence,
            term: self.seat.term,
        }
    }

    /// Until when a claim or renewal sent at `sent` protects this node.
    fn window_from(&self, sent: Instant) -> Instant {
        // Past the clock's range the window is empty, and the store confirms every use.
        sent.checked_add(self.seat.term.window()).unwrap_or(sent)
    }

    /// What the store's clock reads before a claim or renewal is sent. The lease that commit
    /// grants expires no earlier than its term after this.
    async fn store_tick(&self) -> Result<Option<ExpiryTick>, Setback> {
        let tick = self.seat.tables.leases.current_store_tick().await;
        tick.map_err(unread)
    }

    /// [`Self::window_from`] on the store's clock, which read `sent` before the commit.
    fn tick_window_from(&self, sent: Option<ExpiryTick>) -> Option<ExpiryTick> {
        let window = u64::try_from(self.seat.term.window().as_millis()).ok()?;
        // Past the clock's range no window stands, and the store confirms every use.
        sent?.as_raw().checked_add(window).map(ExpiryTick::from_raw)
    }

    async fn renew(&mut self) -> Result<(), Setback> {
        let held: Vec<ShardId> = self.held.keys().copied().collect();
        for shards in held.chunks(self.rows.leases_per_batch.get()) {
            let mut renewing = shards.to_vec();
            while !renewing.is_empty() {
                let mut batch = TableBatch::builder();
                for held in renewing.iter().filter_map(|shard| self.held.get(shard)) {
                    renew_lease(&mut batch, &held.keys, &self.held_term(held.fence));
                }
                let sent_tick = self.store_tick().await?;
                let sent = Instant::now();
                let refused = match commit(&self.seat.tables.leases, batch).await? {
                    LeaseWrite::Committed(_) => {
                        let until = self.window_from(sent);
                        let until_tick = self.tick_window_from(sent_tick);
                        for shard in &renewing {
                            if let Some(held) = self.held.get_mut(shard) {
                                held.serves_until = until;
                                held.serves_until_tick = until_tick;
                            }
                        }
                        break;
                    }
                    LeaseWrite::Refused(refused) => refused,
                };
                // Another node claimed these. Each round loses at least one, so this ends.
                let lost: BTreeSet<TableKey> = refused
                    .conflicts()
                    .map(|conflict| conflict.key.clone())
                    .collect();
                renewing.retain(|shard| {
                    let kept = self
                        .held
                        .get(shard)
                        .is_some_and(|held| !lost.contains(held.keys.fence()));
                    if !kept && let Some(held) = self.held.remove(shard) {
                        held.turns.close();
                    }
                    kept
                });
            }
        }
        Ok(())
    }

    async fn beat(&self) -> Result<(), Setback> {
        let mut batch = TableBatch::builder();
        batch.put_expiring(
            self.rows.member.clone(),
            self.rows.heartbeat.clone(),
            EntryExpiry::AfterMs(self.seat.term.stored_ttl()),
        );
        commit(&self.seat.tables.members, batch).await.map(drop)
    }

    /// Claim or renew the assigner's lease and, holding it, seat the shards anew.
    async fn assign(&mut self) -> Result<(), Setback> {
        let mut batch = TableBatch::builder();
        match self.assigner {
            Some(fence) => renew_lease(&mut batch, &self.rows.assigner, &self.held_term(fence)),
            None => claim_lease(
                &mut batch,
                &self.rows.assigner,
                &self.rows.holder,
                self.seat.term,
            ),
        }
        let LeaseWrite::Committed(committed) = commit(&self.seat.tables.assigner, batch).await?
        else {
            self.assigner = None;
            return Ok(());
        };
        let Some(fence) = self.assigner.or(committed.last_revision) else {
            return Ok(());
        };
        self.assigner = Some(fence);
        let members = self.live_members().await?;
        let holders = self.lease_holders().await?;
        let stored = self.seat.tables.assigner.get(&self.rows.roster).await;
        let stored = stored.map_err(unread)?;
        let current = match &stored {
            Some(entry) => ShardRoster::decode(self.seat.shards, &entry.value)?,
            None => ShardRoster::vacant(self.seat.shards),
        };
        let live = members.keys().copied().collect();
        let next = ShardRoster {
            seats: current.seats.rebalanced(self.seat.shards, &live, &holders),
            members,
        };
        if stored.is_some() && next == current {
            return Ok(());
        }
        let mut batch = TableBatch::builder();
        batch.expect(
            self.rows.assigner.fence().clone(),
            ExpectedEntry::Revision(fence),
        );
        batch.expect(
            self.rows.roster.clone(),
            stored
                .map(|entry| entry.revision)
                .map_or(ExpectedEntry::Absent, ExpectedEntry::Revision),
        );
        batch.put(self.rows.roster.clone(), next.encode()?, None);
        match commit(&self.seat.tables.assigner, batch).await? {
            LeaseWrite::Committed(_) => self.poke(next.members.values()),
            // Another node assigns now.
            LeaseWrite::Refused(_) => self.assigner = None,
        }
        Ok(())
    }

    async fn rows_under(
        &self,
        table: &TableRoute,
        prefix: &[u8],
    ) -> Result<Vec<TableEntry>, Setback> {
        let mut range = TableRange::prefix(prefix).map_err(ProjectionFailure::read_side)?;
        let mut rows = Vec::new();
        loop {
            let page = table
                .scan(range.clone(), self.rows.page)
                .await
                .map_err(unread)?;
            rows.extend(page.entries);
            let Some(after) = page.next_after else {
                return Ok(rows);
            };
            range = TableRange::new(core::ops::Bound::Excluded(after), range.end().clone())
                .map_err(ProjectionFailure::read_side)?;
        }
    }

    /// The members whose rows have not expired. The others' rows are removed.
    async fn live_members(&mut self) -> Result<BTreeMap<MemberId, ShardOwner>, Setback> {
        let rows = self
            .rows_under(&self.seat.tables.members, &self.rows.prefix)
            .await?;
        let mut members = BTreeMap::new();
        let mut heartbeats = BTreeMap::new();
        for row in rows {
            let owner = decode_member(&row.value)?;
            let member = owner.member();
            // Only a row that changed since the last round proves that its member lives. Any
            // other may have expired, also one seen for the first time. Only the store's
            // clock can tell, so the store is asked to remove it if it has.
            let beating = member == self.seat.owner.member()
                || self
                    .heartbeats
                    .get(&member)
                    .is_some_and(|last| *last != row.revision);
            if !beating && self.remove_expired(&row.key).await? == ExpiredMember::Removed {
                continue;
            }
            heartbeats.insert(member, row.revision);
            members.insert(member, owner);
        }
        self.heartbeats = heartbeats;
        Ok(members)
    }

    async fn remove_expired(&self, member: &TableKey) -> Result<ExpiredMember, Setback> {
        let mut batch = TableBatch::builder();
        batch.expect(member.clone(), ExpectedEntry::AbsentOrStoreExpired);
        batch.delete(member.clone());
        Ok(match commit(&self.seat.tables.members, batch).await? {
            LeaseWrite::Committed(_) => ExpiredMember::Removed,
            LeaseWrite::Refused(_) => ExpiredMember::Live,
        })
    }

    /// Who last held each shard and has not released it.
    async fn lease_holders(&self) -> Result<BTreeMap<ShardId, MemberId>, Setback> {
        let prefix = LeaseKeys::terms(&self.rows.prefix);
        Ok(self
            .rows_under(&self.seat.tables.leases, &prefix)
            .await?
            .into_iter()
            .filter_map(|row| {
                let shard = GroupRows::shard_at(self.seat.shards, &prefix, &row.key)?;
                let holder = <[u8; 16]>::try_from(&*row.value).ok()?;
                Some((shard, MemberId::from_bytes(holder)))
            })
            .collect())
    }

    async fn read_roster(&mut self) -> Result<(), Setback> {
        let stored = self
            .seat
            .tables
            .assigner
            .get(&self.rows.roster)
            .await
            .map_err(unread)?;
        if let Some(entry) = stored {
            self.roster = ShardRoster::decode(self.seat.shards, &entry.value)?;
        }
        Ok(())
    }

    /// Stop serving the shards seated elsewhere, let their turns end and release them.
    async fn hand_off(&mut self) -> Result<(), Setback> {
        let member = self.seat.owner.member();
        let seats = &self.roster.seats;
        let stays = |shard: &ShardId| seats.seat(*shard).designated() == Some(member);
        // A shard that came back before its lease was released is claimed anew.
        self.leaving.retain(|shard, _| !stays(shard));
        let quitting: BTreeMap<ShardId, HeldShard> =
            self.held.extract_if(.., |shard, _| !stays(shard)).collect();
        if quitting.is_empty() && self.leaving.is_empty() {
            return Ok(());
        }
        // Until the store took a lease back, the next round releases it again.
        self.leaving
            .extend(quitting.iter().map(|(shard, held)| (*shard, held.clone())));
        // New commands go to the next owner from here on.
        self.publish();
        self.quiesce(quitting.values()).await;
        let next: BTreeSet<MemberId> = self
            .leaving
            .keys()
            .filter_map(|shard| self.roster.seats.seat(*shard).designated())
            .collect();
        self.release().await?;
        self.poke(
            next.iter()
                .filter_map(|member| self.roster.members.get(member)),
        );
        Ok(())
    }

    /// Wait a bounded time for the turns in progress. One that outlasts it cannot commit
    /// after the next owner's claim.
    async fn quiesce<'shard>(&self, shards: impl Iterator<Item = &'shard HeldShard> + Clone) {
        let idle = join_all(
            shards
                .clone()
                .map(|shard| shard.turns.acquire_many(SHARD_TURNS)),
        );
        let _idle_or_fenced = timeout(self.seat.term.renew_every(), idle).await;
        for shard in shards {
            shard.turns.close();
        }
    }

    /// Give back the lease of every leaving shard. One stays listed until the store took its
    /// lease back or another node had claimed it.
    async fn release(&mut self) -> Result<(), Setback> {
        for held in self.leaving.values() {
            held.turns.close();
        }
        while !self.leaving.is_empty() {
            let mut batch = TableBatch::builder();
            let releasing: Vec<ShardId> = self
                .leaving
                .iter()
                .take(self.rows.leases_per_batch.get())
                .map(|(shard, held)| {
                    release_lease(&mut batch, &held.keys, held.fence);
                    *shard
                })
                .collect();
            match commit(&self.seat.tables.leases, batch).await? {
                LeaseWrite::Committed(_) => {
                    for shard in &releasing {
                        self.leaving.remove(shard);
                    }
                }
                // Each refusal names at least one lost lease, so this ends.
                LeaseWrite::Refused(refused) => {
                    let lost: BTreeSet<&TableKey> =
                        refused.conflicts().map(|conflict| &conflict.key).collect();
                    self.leaving
                        .retain(|_, held| !lost.contains(held.keys.fence()));
                }
            }
        }
        Ok(())
    }

    /// Claim every shard seated here whose lease nobody else holds.
    async fn claim_designated(&mut self) -> Result<(), Setback> {
        let member = self.seat.owner.member();
        let missing: Vec<ShardId> = self
            .seat
            .shards
            .shards()
            .filter(|shard| {
                !self.held.contains_key(shard)
                    && self.roster.seats.seat(*shard).designated() == Some(member)
            })
            .collect();
        let mut claimed = Vec::new();
        let outcome = self.claim_missing(&missing, &mut claimed).await;
        // What the store granted before it refused the rest is held all the same.
        self.adopt(claimed).await?;
        outcome
    }

    /// Add to `claimed` each shard of `missing` that this node claimed, or whose lease was
    /// already taken and may be this node's own.
    async fn claim_missing(
        &self,
        missing: &[ShardId],
        claimed: &mut Vec<ClaimedShard>,
    ) -> Result<(), Setback> {
        for shards in missing.chunks(self.rows.leases_per_batch.get()) {
            let mut claiming = shards
                .iter()
                .map(|shard| Ok((*shard, self.rows.shard(*shard)?)))
                .collect::<Result<BTreeMap<_, _>, Setback>>()?;
            while !claiming.is_empty() {
                let mut batch = TableBatch::builder();
                for keys in claiming.values() {
                    claim_lease(&mut batch, keys, &self.rows.holder, self.seat.term);
                }
                let sent_tick = self.store_tick().await?;
                let sent = Instant::now();
                match commit(&self.seat.tables.leases, batch).await? {
                    LeaseWrite::Committed(_) => {
                        let serves_until = self.window_from(sent);
                        let serves_until_tick = self.tick_window_from(sent_tick);
                        claimed.extend(claiming.into_iter().map(|(shard, keys)| ClaimedShard {
                            shard,
                            keys,
                            serves_until,
                            serves_until_tick,
                        }));
                        break;
                    }
                    LeaseWrite::Refused(refused) => {
                        let taken: BTreeSet<&TableKey> =
                            refused.conflicts().map(|conflict| &conflict.key).collect();
                        // An earlier claim of this node may have been granted without its
                        // knowledge. Its window is unknown, so it is taken as passed.
                        claimed.extend(
                            claiming
                                .extract_if(.., |_, keys| taken.contains(keys.term()))
                                .map(|(shard, keys)| ClaimedShard {
                                    shard,
                                    keys,
                                    serves_until: sent,
                                    serves_until_tick: None,
                                }),
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Learn the fences of `claimed`. A commit reports only the last revision it wrote.
    async fn adopt(&mut self, claimed: Vec<ClaimedShard>) -> Result<(), Setback> {
        if claimed.is_empty() {
            return Ok(());
        }
        let prefix = LeaseKeys::fences(&self.rows.prefix);
        let fences: BTreeMap<TableKey, NonZeroU64> = self
            .rows_under(&self.seat.tables.leases, &prefix)
            .await?
            .into_iter()
            // Another holder means that the lease is that node's. While the fence names this
            // one, no other node has claimed the shard since.
            .filter(|row| row.value == self.rows.holder)
            .map(|row| (row.key, row.revision))
            .collect();
        for ClaimedShard {
            shard,
            keys,
            serves_until,
            serves_until_tick,
        } in claimed
        {
            let Some(fence) = fences.get(keys.fence()).copied() else {
                continue;
            };
            self.held.insert(
                shard,
                HeldShard {
                    keys,
                    fence,
                    serves_until,
                    serves_until_tick,
                    turns: Arc::new(Semaphore::new(turns())),
                },
            );
        }
        Ok(())
    }

    /// Tell other nodes that the group changed. They find out by themselves later.
    fn poke<'owner>(&self, owners: impl Iterator<Item = &'owner ShardOwner>) {
        let Some(outbound) = &self.wiring.outbound else {
            return;
        };
        let Ok(frame) = poke_frame(&self.seat.group) else {
            return;
        };
        for owner in owners.filter(|owner| owner.member() != self.seat.owner.member()) {
            let _sent_or_noticed_later = outbound.try_send(ShardDispatch {
                to: owner.clone(),
                request: frame.clone(),
                reply: None,
            });
        }
    }

    async fn leave(&mut self) -> Result<(), Setback> {
        let held = core::mem::take(&mut self.held);
        self.publish();
        self.quiesce(held.values()).await;
        self.leaving.extend(held);
        self.release().await?;
        let mut batch = TableBatch::builder();
        batch.delete(self.rows.member.clone());
        commit(&self.seat.tables.members, batch).await.map(drop)?;
        if let Some(fence) = self.assigner.take() {
            let mut batch = TableBatch::builder();
            release_lease(&mut batch, &self.rows.assigner, fence);
            commit(&self.seat.tables.assigner, batch).await.map(drop)?;
        }
        let next: BTreeSet<MemberId> = self
            .roster
            .seats
            .iter()
            .filter_map(ShardSeat::designated)
            .collect();
        self.poke(
            next.iter()
                .filter_map(|member| self.roster.members.get(member)),
        );
        Ok(())
    }
}

/// A shard this node may hold, once a fence in its name is found.
struct ClaimedShard {
    shard: ShardId,
    keys: LeaseKeys,
    serves_until: Instant,
    serves_until_tick: Option<ExpiryTick>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExpiredMember {
    Removed,
    Live,
}

const fn turns() -> usize {
    SHARD_TURNS as usize
}
