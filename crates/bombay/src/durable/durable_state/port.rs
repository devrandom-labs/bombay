//! The single writer of one state row.

use core::marker::PhantomData;
use core::num::NonZeroU64;
use std::sync::Arc;

use mnesis_store::table::{TableKey, TableRejection};
use tokio::time::sleep;

use super::super::error_cause::SharedError;
use super::super::job::PlanStop;
use super::super::job::codec::expiry_of;
use super::super::job::queue::{Contention, StateChangeOrigin, StateJob, plan_state_jobs};
use super::super::sharding::{LayoutRecord, ShardPlacement, ShardRefusal, TurnSeat};
use super::super::state_table::{
    CommitTablesError, RoutedBatch, StateTableReadError, TableRoute, commit_routed,
};
use super::super::transaction::{LeaseSettlement, TurnGrant, TurnLeaseRequest};
use super::effect::{DecidedState, ErasedStateCommand};
use super::row::{Liveness, RowEffect, RowWrite, StoredRow};
use super::turn::StateTurn;
use super::{DurableState, DurableStateError};
use crate::domain::placement::ShardId;
use crate::entity::EntityId;
use crate::entity::durable::sealed::Sealed;
use crate::entity::durable::{DurablePort, Progress, SessionUpdate};
use crate::ports::job::PersistentClock;

/// The bit set in every number that stands for a revision where a change replaced no row. A
/// store counts its revisions up from one and does not reach it.
const NO_REVISION: NonZeroU64 = NonZeroU64::new(1 << 63).expect("one bit of the number is set");

/// Runs the commands of one [`DurableState`] family against its table.
pub(crate) struct StateTablePort<M> {
    table: TableRoute,
    clock: PersistentClock,
    placement: ShardPlacement,
    layout: Option<LayoutRecord>,
    state: PhantomData<fn() -> M>,
}

impl<M> Clone for StateTablePort<M> {
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            clock: self.clock.clone(),
            placement: self.placement.clone(),
            layout: self.layout.clone(),
            state: PhantomData,
        }
    }
}

/// One resident's view of its row.
pub(crate) struct StateSession<M> {
    key: TableKey,
    shard: Option<ShardId>,
    /// `None` until the row is read, and again after a write whose outcome is unknown.
    row: Option<KnownRow<M>>,
}

/// A row and the shard tenure it was read or written under. Under another tenure it may be
/// out of date.
struct KnownRow<M> {
    stored: StoredRow<M>,
    fence: Option<NonZeroU64>,
}

/// What a resident does after a write that did not commit.
struct WriteStop<E: core::error::Error + 'static> {
    error: DurableStateError<E>,
    resident: ResidentFate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ResidentFate {
    /// The row is as the resident knows it.
    Keep,
    /// The row may have changed.
    Reload,
    /// Another writer owns the row.
    Retire,
}

impl<E: core::error::Error + 'static> WriteStop<E> {
    const fn unwritten(error: DurableStateError<E>) -> Self {
        Self {
            error,
            resident: ResidentFate::Keep,
        }
    }
}

impl<E: core::error::Error + 'static> From<PlanStop> for WriteStop<E> {
    fn from(stop: PlanStop) -> Self {
        Self::unwritten(match stop {
            PlanStop::NotApplied(cause) => DurableStateError::NotApplied(cause),
            PlanStop::Store(cause) => DurableStateError::Read(cause),
            PlanStop::Row(cause) => DurableStateError::Read(SharedError::new(cause)),
            PlanStop::Encode(cause) => DurableStateError::Unstorable(cause),
            PlanStop::Unbuildable(cause) => DurableStateError::Unstorable(SharedError::new(cause)),
            PlanStop::Rejected(cause) => DurableStateError::Unstorable(SharedError::new(cause)),
            PlanStop::Stopped => DurableStateError::Stopped,
        })
    }
}

impl<E: core::error::Error + 'static> From<ShardRefusal> for WriteStop<E> {
    fn from(refusal: ShardRefusal) -> Self {
        Self {
            error: DurableStateError::Shard(refusal),
            resident: ResidentFate::Reload,
        }
    }
}

impl<E: core::error::Error + 'static> From<StateTableReadError> for DurableStateError<E> {
    fn from(error: StateTableReadError) -> Self {
        match error {
            StateTableReadError::Rejected(cause) => Self::Read(SharedError::new(cause)),
            StateTableReadError::NotApplied(cause) => Self::NotApplied(cause),
            StateTableReadError::Store(cause) => Self::Read(cause),
            StateTableReadError::Stopped => Self::Stopped,
        }
    }
}

/// Where the row stands after a committed write.
struct WrittenRow {
    /// The revision the write replaced; `None` when there was no row left to replace.
    replaced: Option<NonZeroU64>,
    /// The revision it left, or `None` when it changed no row.
    revision: Option<NonZeroU64>,
}

/// One decided change of the row at `key` and the jobs that commit with it.
struct StateWrite<'session> {
    key: &'session TableKey,
    seat: &'session TurnSeat,
    row: RowWrite,
    jobs: Vec<StateJob>,
    /// What the jobs' identities name as the change's revision.
    origin: NonZeroU64,
    /// Whether the row had expired when the command was decided.
    decided: Liveness,
}

impl<M: DurableState> StateTablePort<M> {
    pub(super) const fn new(
        table: TableRoute,
        clock: PersistentClock,
        placement: ShardPlacement,
        layout: Option<LayoutRecord>,
    ) -> Self {
        Self {
            table,
            clock,
            placement,
            layout,
            state: PhantomData,
        }
    }

    pub(super) const fn table(&self) -> &TableRoute {
        &self.table
    }

    pub(super) const fn clock(&self) -> &PersistentClock {
        &self.clock
    }

    pub(super) const fn placement(&self) -> &ShardPlacement {
        &self.placement
    }

    pub(super) const fn layout(&self) -> Option<&LayoutRecord> {
        self.layout.as_ref()
    }

    pub(super) fn shard_of(&self, id: &M::Id) -> Option<ShardId> {
        self.placement.shard_of(&M::shard_key(id))
    }

    async fn load(&self, key: &TableKey) -> Result<StoredRow<M>, DurableStateError<M::Error>> {
        StoredRow::decode(self.table.get(key).await?)
    }

    /// The state stored now, read without a resident.
    pub(super) async fn read(
        &self,
        key: &TableKey,
    ) -> Result<Option<M>, DurableStateError<M::Error>> {
        let row = self.load(key).await?;
        // The row was read for this call alone, so nothing else shares its state.
        Ok(row
            .into_live(expiry_of(self.clock.now()))
            .and_then(Arc::into_inner))
    }

    /// Commit `write` over the row at `replaced`.
    async fn commit(
        &self,
        write: &StateWrite<'_>,
        replaced: Option<NonZeroU64>,
        progress: &mut Progress<Result<(), DurableStateError<M::Error>>>,
    ) -> Result<WrittenRow, WriteStop<M::Error>> {
        let mut replaced = replaced;
        let mut contention = Contention::new();
        loop {
            let batches = self.batches(write, replaced).await?;
            if batches.is_empty() {
                // The decision stands on the state in memory alone.
                write.seat.confirm().await?;
                return Ok(WrittenRow {
                    replaced,
                    revision: None,
                });
            }
            progress.submitted();
            let refused = match commit_routed(batches).await {
                // The row's own batch comes first.
                Ok(committed) => {
                    return Ok(WrittenRow {
                        replaced,
                        revision: committed.first().and_then(|row| row.last_revision),
                    });
                }
                Err(refused) => refused,
            };
            let verdict = self.judge(refused, write.seat);
            if let CommitVerdict::RowConflict { .. }
            | CommitVerdict::JobConflict
            | CommitVerdict::ShardMoved(_) = verdict
            {
                progress.not_applied();
            }
            match verdict {
                CommitVerdict::RowConflict { found } => {
                    let swept =
                        write.decided == Liveness::Expired && replaced.is_some() && found.is_none();
                    if !swept {
                        return Err(WriteStop {
                            error: DurableStateError::Superseded { found },
                            resident: ResidentFate::Retire,
                        });
                    }
                    // The sweeper deleted the expired row. The command was decided as if
                    // there were none, so its decision still stands.
                    replaced = None;
                }
                CommitVerdict::JobConflict => match contention.lost_again() {
                    Ok(wait) => sleep(wait).await,
                    Err(contended) => {
                        return Err(WriteStop::unwritten(DurableStateError::NotApplied(
                            SharedError::new(contended),
                        )));
                    }
                },
                CommitVerdict::ShardMoved(refusal) => {
                    if let Some(clerk) = self.placement.clerk() {
                        clerk.nudge();
                    }
                    return Err(refusal.into());
                }
                CommitVerdict::Stop(stop) => return Err(stop),
            }
        }
    }

    /// The batches that write `write`, the row's own first; none when nothing changes.
    async fn batches(
        &self,
        write: &StateWrite<'_>,
        replaced: Option<NonZeroU64>,
    ) -> Result<Vec<RoutedBatch>, PlanStop> {
        if write.jobs.is_empty() && write.row.changes(replaced) == RowEffect::Same {
            return Ok(Vec::new());
        }
        let origin = StateChangeOrigin {
            table: self.table.table(),
            key: write.key,
            revision: write.origin,
        };
        let jobs = plan_state_jobs(&write.jobs, &origin).await?;
        let batch = write
            .row
            .batch(write.key, replaced)
            .map_err(PlanStop::Unbuildable)?;
        let mut batches = vec![RoutedBatch {
            route: self.table.clone(),
            batch,
        }];
        batches.extend(jobs);
        batches.extend(write.seat.precondition().map_err(PlanStop::Unbuildable)?);
        Ok(batches)
    }

    fn judge(&self, refused: CommitTablesError, seat: &TurnSeat) -> CommitVerdict<M::Error> {
        let error = match refused {
            CommitTablesError::Rejected {
                table,
                rejection: TableRejection::Conflict { first, .. },
            } => {
                if table == *self.table.table() {
                    return CommitVerdict::RowConflict {
                        found: first.actual,
                    };
                }
                return match seat.guard().filter(|guard| guard.guards(&table)) {
                    Some(guard) => CommitVerdict::ShardMoved(ShardRefusal::Moved {
                        shard: guard.shard(),
                    }),
                    None => CommitVerdict::JobConflict,
                };
            }
            CommitTablesError::Uncertain(cause) => {
                return CommitVerdict::Stop(WriteStop {
                    error: DurableStateError::Uncertain(cause),
                    resident: ResidentFate::Reload,
                });
            }
            CommitTablesError::NotApplied(cause) => DurableStateError::NotApplied(cause),
            CommitTablesError::Stopped => DurableStateError::Stopped,
            lasting @ (CommitTablesError::Rejected { .. }
            | CommitTablesError::DuplicateTable { .. }
            | CommitTablesError::DifferentStores) => {
                DurableStateError::Unstorable(SharedError::new(lasting))
            }
        };
        CommitVerdict::Stop(WriteStop::unwritten(error))
    }

    /// Run one command against `row`, which the caller loaded.
    async fn run(
        &self,
        turn: RowTurn<'_, M>,
        command: ErasedStateCommand<M>,
        progress: &mut Progress<Result<(), DurableStateError<M::Error>>>,
    ) -> SessionEnd<M> {
        let RowTurn { key, seat, row } = turn;
        // A resident may stay warm past its state's expiry, so every command looks again.
        let decided = row.liveness(expiry_of(self.clock.now()));
        let DecidedState {
            change,
            expires_at,
            jobs,
        } = match command.decide(row.seen(decided).map(|state| &**state)) {
            Ok(decision) => decision,
            Err(rejection) => {
                // A refusal, too, must rest on the current state.
                return match seat.confirm().await {
                    Ok(()) => {
                        progress.settle(Err(DurableStateError::Rejected(rejection)));
                        SessionEnd::Resume(Some(row))
                    }
                    Err(refusal) => {
                        progress.settle(Err(refusal.into()));
                        SessionEnd::Resume(None)
                    }
                };
            }
        };
        let planned = jobs
            .map_err(DurableStateError::Unstorable)
            .and_then(|jobs| {
                let write =
                    RowWrite::of(&change, expires_at, row.seen(decided).map(|state| &**state))
                        .map_err(DurableStateError::Unstorable)?;
                let origin = origin_revision(&write, row.revision(), &jobs)
                    .map_err(|cause| DurableStateError::NotApplied(SharedError::new(cause)))?;
                Ok(StateWrite {
                    key,
                    seat,
                    row: write,
                    jobs,
                    origin,
                    decided,
                })
            });
        let write = match planned {
            Ok(write) => write,
            Err(error) => {
                progress.settle(Err(error));
                return SessionEnd::Resume(Some(row));
            }
        };
        match self.commit(&write, row.revision(), progress).await {
            Ok(WrittenRow { replaced, revision }) => {
                progress.settle(Ok(()));
                SessionEnd::Resume(
                    row.replaced_at(replaced)
                        .after(change, &write.row, revision),
                )
            }
            Err(WriteStop { error, resident }) => {
                progress.settle(Err(error));
                match resident {
                    ResidentFate::Keep => SessionEnd::Resume(Some(row)),
                    ResidentFate::Reload => SessionEnd::Resume(None),
                    ResidentFate::Retire => SessionEnd::Retire,
                }
            }
        }
    }
}

/// A resident's row, for the length of one turn.
struct RowTurn<'turn, M> {
    key: &'turn TableKey,
    seat: &'turn TurnSeat,
    row: StoredRow<M>,
}

/// Whether a resident goes on after a command, and with which row.
enum SessionEnd<M> {
    Resume(Option<StoredRow<M>>),
    Retire,
}

enum CommitVerdict<E: core::error::Error + 'static> {
    /// Another writer changed the state row.
    RowConflict {
        found: Option<NonZeroU64>,
    },
    /// Another writer changed a queue's rows. The decision is unaffected.
    JobConflict,
    /// Another node claimed the shard. Nothing was written.
    ShardMoved(ShardRefusal),
    Stop(WriteStop<E>),
}

/// The revision that identifies `write` to the jobs it carries. A store never uses a
/// revision twice, so the replaced one names the change; a change that replaces no row gets
/// a random number.
fn origin_revision(
    write: &RowWrite,
    replaced: Option<NonZeroU64>,
    jobs: &[StateJob],
) -> Result<NonZeroU64, getrandom::Error> {
    match (write, replaced) {
        (RowWrite::Put { .. } | RowWrite::Delete, Some(revision)) => Ok(revision),
        _ if jobs.is_empty() => Ok(NO_REVISION),
        _ => getrandom::u64().map(|random| NO_REVISION | random),
    }
}

impl<M: DurableState> Sealed for StateTablePort<M> {}

impl<M: DurableState> DurablePort for StateTablePort<M> {
    type Id = M::Id;
    type Request = StateTurn<M>;
    type Outcome = Result<(), DurableStateError<M::Error>>;
    type Session = StateSession<M>;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session {
        StateSession {
            key: M::key(id.get()),
            shard: self.shard_of(id.get()),
            row: None,
        }
    }

    async fn execute(
        &self,
        session: Self::Session,
        request: Self::Request,
        progress: &mut Progress<Self::Outcome>,
    ) -> SessionUpdate<Self::Session> {
        if request.is_abandoned() {
            progress.settle(Ok(()));
            return SessionUpdate::Resume(session);
        }
        let StateSession { key, shard, row } = session;
        let seat = match self.placement.admit(shard).await {
            Ok(seat) => seat,
            Err(refusal) => {
                progress.settle(Err(refusal.into()));
                return SessionUpdate::Resume(StateSession {
                    key,
                    shard,
                    row: None,
                });
            }
        };
        let fence = seat.fence();
        let known = row.filter(|known| known.fence == fence);
        let row = match known {
            Some(known) => known.stored,
            None => match self.load(&key).await {
                Ok(row) => row,
                Err(error) => {
                    progress.settle(Err(error));
                    return SessionUpdate::Resume(StateSession {
                        key,
                        shard,
                        row: None,
                    });
                }
            },
        };
        let end = match request {
            StateTurn::Command(command) => {
                let turn = RowTurn {
                    key: &key,
                    seat: &seat,
                    row,
                };
                self.run(turn, command, progress).await
            }
            StateTurn::Read(reply) => {
                let live = row.live(expiry_of(self.clock.now())).cloned();
                let confirmed = seat.confirm().await;
                let kept = confirmed.is_ok().then_some(row);
                if confirmed.is_ok() {
                    let _reader_gone = reply.send(live);
                }
                progress.settle(confirmed.map_err(DurableStateError::Shard));
                SessionEnd::Resume(kept)
            }
            StateTurn::Lease(request) => {
                let turn = LentTurn { key: &key, row };
                self.lend(turn, seat, request, progress).await
            }
        };
        match end {
            SessionEnd::Resume(row) => SessionUpdate::Resume(StateSession {
                key,
                shard,
                row: row.map(|stored| KnownRow { stored, fence }),
            }),
            SessionEnd::Retire => SessionUpdate::Drain,
        }
    }
}

/// A resident's row on its way to a transaction.
struct LentTurn<'turn, M> {
    key: &'turn TableKey,
    row: StoredRow<M>,
}

impl<M: DurableState> StateTablePort<M> {
    /// Lend the turn to a transaction and take back the row it leaves.
    async fn lend(
        &self,
        turn: LentTurn<'_, M>,
        seat: TurnSeat,
        request: TurnLeaseRequest,
        progress: &mut Progress<Result<(), DurableStateError<M::Error>>>,
    ) -> SessionEnd<M> {
        let LentTurn { key, row } = turn;
        let entry = match row.entry(key) {
            Ok(entry) => entry,
            Err(cause) => {
                progress.settle(Err(DurableStateError::Unstorable(cause)));
                return SessionEnd::Resume(Some(row));
            }
        };
        let settlement = request.lend(TurnGrant { entry, seat }).await;
        progress.settle(Ok(()));
        SessionEnd::Resume(match settlement {
            LeaseSettlement::RollbackClean => Some(row),
            LeaseSettlement::EvictUncertain | LeaseSettlement::EvictAbandoned(_) => None,
            // What does not decode is read again, and then reported to its caller.
            LeaseSettlement::Commit(entry) => StoredRow::decode(entry).ok(),
        })
    }
}
