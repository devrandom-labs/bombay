//! The single writer of one state row.

use core::marker::PhantomData;
use core::num::NonZeroU64;

use mnesis_store::table::{TableKey, TableRejection};
use tokio::time::sleep;

use super::super::error_cause::SharedError;
use super::super::job::PlanStop;
use super::super::job::codec::expiry_of;
use super::super::job::queue::{Contention, StateChangeOrigin, StateJob, plan_state_jobs};
use super::super::state_table::{
    CommitTablesError, RoutedBatch, StateTableReadError, TableRoute, commit_routed,
};
use super::effect::{DecidedState, ErasedStateCommand};
use super::row::{Liveness, RowEffect, RowWrite, StoredRow};
use super::{DurableState, DurableStateError};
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
    state: PhantomData<fn() -> M>,
}

impl<M> Clone for StateTablePort<M> {
    fn clone(&self) -> Self {
        Self {
            table: self.table.clone(),
            clock: self.clock.clone(),
            state: PhantomData,
        }
    }
}

/// One resident's view of its row.
pub(crate) struct StateSession<M> {
    key: TableKey,
    /// `None` until the row is read, and again after a write whose outcome is unknown.
    row: Option<StoredRow<M>>,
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
    row: RowWrite,
    jobs: Vec<StateJob>,
    /// What the jobs' identities name as the change's revision.
    origin: NonZeroU64,
    /// Whether the row had expired when the command was decided.
    decided: Liveness,
}

impl<M: DurableState> StateTablePort<M> {
    pub(super) fn new(table: TableRoute, clock: PersistentClock) -> Self {
        Self {
            table,
            clock,
            state: PhantomData,
        }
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
        Ok(row.into_live(expiry_of(self.clock.now())))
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
            let verdict = self.judge(refused);
            if let CommitVerdict::RowConflict { .. } | CommitVerdict::JobConflict = verdict {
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
        Ok(batches)
    }

    fn judge(&self, refused: CommitTablesError) -> CommitVerdict<M::Error> {
        let error = match refused {
            CommitTablesError::Rejected {
                table,
                rejection: TableRejection::Conflict { first, .. },
            } => {
                return if table == *self.table.table() {
                    CommitVerdict::RowConflict {
                        found: first.actual,
                    }
                } else {
                    CommitVerdict::JobConflict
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
        key: &TableKey,
        row: StoredRow<M>,
        command: ErasedStateCommand<M>,
        progress: &mut Progress<Result<(), DurableStateError<M::Error>>>,
    ) -> SessionEnd<M> {
        // A resident may stay warm past its state's expiry, so every command looks again.
        let decided = row.liveness(expiry_of(self.clock.now()));
        let DecidedState {
            change,
            expires_at,
            jobs,
        } = match command.decide(row.seen(decided)) {
            Ok(decision) => decision,
            Err(rejection) => {
                progress.settle(Err(DurableStateError::Rejected(rejection)));
                return SessionEnd::Resume(Some(row));
            }
        };
        let planned = jobs
            .map_err(DurableStateError::Unstorable)
            .and_then(|jobs| {
                let write = RowWrite::of(&change, expires_at, row.seen(decided))
                    .map_err(DurableStateError::Unstorable)?;
                let origin = origin_revision(&write, row.revision(), &jobs)
                    .map_err(|cause| DurableStateError::NotApplied(SharedError::new(cause)))?;
                Ok(StateWrite {
                    key,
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
    type Request = ErasedStateCommand<M>;
    type Outcome = Result<(), DurableStateError<M::Error>>;
    type Session = StateSession<M>;

    fn open(&self, id: EntityId<Self::Id>) -> Self::Session {
        StateSession {
            key: M::key(id.get()),
            row: None,
        }
    }

    async fn execute(
        &self,
        session: Self::Session,
        request: Self::Request,
        progress: &mut Progress<Self::Outcome>,
    ) -> SessionUpdate<Self::Session> {
        let StateSession { key, row } = session;
        let row = match row {
            Some(row) => row,
            None => match self.load(&key).await {
                Ok(row) => row,
                Err(error) => {
                    progress.settle(Err(error));
                    return SessionUpdate::Resume(StateSession { key, row: None });
                }
            },
        };
        match self.run(&key, row, request, progress).await {
            SessionEnd::Resume(row) => SessionUpdate::Resume(StateSession { key, row }),
            SessionEnd::Retire => SessionUpdate::Drain,
        }
    }
}
