//! Transactions over [`DurableState`] entities.

use core::fmt;
use core::time::Duration;

use mnesis_store::StreamKey;
use mnesis_store::table::ExpiryTick;
use serde::Serialize;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::super::durable_state::{DurableState, StateEntities};
use super::super::error_cause::SharedError;
use super::super::job::codec::{decode_versioned, encode_versioned, expiry_of};
use super::super::job::{JobChange, JobQueue};
use super::super::sharding::{LayoutRecord, ShardRefusal};
use super::super::state_table::TableRoute;
use super::TransactionError;
use super::commit::{ConflictRetries, TransactionRows};
use super::lease::{AwaitedTurn, EntityTurnLease, TurnGrant, TurnLeasePair, TurnLeaseRequest};
use super::rows::{RowAccess, RowChange, RowName, WorkspaceError, WorkspaceRow, WorkspaceRows};
use super::tables::TableTransaction;
use crate::domain::placement::ShardId;
use crate::ports::identity::ProtocolName;
use crate::ports::job::{JobQueueSchema, PersistentClock, PersistentTimestamp};

/// A cloneable handle that starts [`Transaction`]s and [`TableTransaction`]s on an
/// application's runtime.
///
/// Obtain one from [`OpenApp::transactions`](crate::OpenApp::transactions) or
/// [`RunningApp::transactions`](crate::RunningApp::transactions) and clone it into actors or
/// HTTP routes before `RunningApp::run_until_shutdown_signal` or `RunningApp::serve` consumes
/// the application.
#[derive(Clone, Debug)]
pub struct Transactions {
    executor: Handle,
}

impl Transactions {
    pub(crate) const fn new(executor: Handle) -> Self {
        Self { executor }
    }

    /// Begin one atomic change of several [`DurableState`] entities and job queues.
    #[must_use = "a transaction does nothing until it is run"]
    pub fn transaction(&self) -> Transaction {
        Transaction {
            scope: self.clone(),
            participants: Vec::new(),
            calls: JoinSet::new(),
            queues: Vec::new(),
            lease_timeout: Transaction::LEASE_TIMEOUT,
            retries: ConflictRetries::standard(),
        }
    }

    /// Begin one atomic change of several [`StateTable`](crate::durable::StateTable)s and job
    /// queues.
    #[must_use = "a transaction does nothing until it is run"]
    pub const fn table_transaction(&self) -> TableTransaction {
        TableTransaction::new()
    }
}

/// Why an entity lent no turn, without the entity's own error type.
#[derive(Debug)]
pub(crate) enum LeaseRefusal {
    Shard(ShardRefusal),
    NotApplied(SharedError),
    Failed(SharedError),
    Stopped,
}

impl<E: core::error::Error + 'static> From<LeaseRefusal> for TransactionError<E> {
    fn from(refusal: LeaseRefusal) -> Self {
        match refusal {
            LeaseRefusal::Shard(refusal) => Self::Shard(refusal),
            LeaseRefusal::NotApplied(cause) => Self::NotApplied(cause),
            LeaseRefusal::Failed(cause) => Self::Participant(cause),
            LeaseRefusal::Stopped => Self::Stopped,
        }
    }
}

/// How one participant's call ended.
struct EndedCall {
    name: RowName,
    result: Result<(), LeaseRefusal>,
}

struct Participant {
    name: RowName,
    route: TableRoute,
    access: RowAccess,
    clock: PersistentClock,
    group: Option<ProtocolName>,
    shard: Option<ShardId>,
    layout: Option<LayoutRecord>,
    /// Lets the participant's call ask for its turn.
    go: oneshot::Sender<()>,
    turn: AwaitedTurn,
}

/// One atomic change of declared entities and job queues.
///
/// While it runs, no command of a declared entity does. Commands sent meanwhile wait and
/// then see what the transaction committed.
#[must_use = "a transaction does nothing until it is run"]
pub struct Transaction {
    scope: Transactions,
    participants: Vec<Participant>,
    /// One call per participant, waiting for its `go`. Dropping the transaction ends them.
    calls: JoinSet<EndedCall>,
    queues: Vec<StreamKey>,
    lease_timeout: Duration,
    retries: ConflictRetries,
}

impl Transaction {
    /// How long a transaction waits for all of its turns unless it is told otherwise.
    const LEASE_TIMEOUT: Duration = Duration::from_secs(5);

    /// Let the transaction read entity `id`.
    pub fn read<M: DurableState>(self, family: &StateEntities<M>, id: &M::Id) -> Self {
        self.declare(family, id, RowAccess::Read)
    }

    /// Let the transaction read and write entity `id`.
    pub fn write<M: DurableState>(self, family: &StateEntities<M>, id: &M::Id) -> Self {
        self.declare(family, id, RowAccess::Write)
    }

    fn declare<M: DurableState>(
        mut self,
        family: &StateEntities<M>,
        id: &M::Id,
        access: RowAccess,
    ) -> Self {
        let name = family.row_name(id);
        let known = self
            .participants
            .iter()
            .position(|participant| participant.name == name);
        if let Some(known) = known.and_then(|position| self.participants.get_mut(position)) {
            known.access = known.access.max(access);
            return self;
        }
        let TurnLeasePair { request, awaited } = TurnLeaseRequest::pair();
        let (go, gate) = oneshot::channel();
        let entity = family.get(id.clone());
        let ended = name.clone();
        self.calls.spawn_on(
            async move {
                let result = match gate.await {
                    Ok(()) => entity.lend_turn(request).await,
                    // The transaction ended before this participant's turn.
                    Err(_transaction_gone) => Ok(()),
                };
                EndedCall {
                    name: ended,
                    result,
                }
            },
            &self.scope.executor,
        );
        self.participants.push(Participant {
            name,
            route: family.route().clone(),
            access,
            clock: family.clock().clone(),
            group: family.group().cloned(),
            shard: family.shard_of(id),
            layout: family.layout().cloned(),
            go,
            turn: awaited,
        });
        self
    }

    /// Let the transaction enqueue and cancel jobs of `queue`.
    pub fn with_job_queue<Q: JobQueueSchema>(mut self, queue: &JobQueue<Q>) -> Self {
        self.queues.push(queue.table().table().clone());
        self
    }

    /// Give up when the entities have not all granted their turns after `timeout`.
    pub const fn lease_timeout(mut self, timeout: Duration) -> Self {
        self.lease_timeout = timeout;
        self
    }

    /// Decide at most this many times again after losing a race for a row.
    pub const fn max_retries(mut self, retries: u32) -> Self {
        self.retries = ConflictRetries::new(retries);
        self
    }

    /// Take the turns, decide with `decide` and commit what it wrote to the workspace.
    ///
    /// `decide` may run several times and must be pure. When this returns `Ok`, every later
    /// command and read sees the commit. Dropping the future gives the turns back.
    ///
    /// # Errors
    /// Only after [`TransactionError::Uncertain`] may anything have been written.
    pub async fn run<Out, E, Decide>(self, mut decide: Decide) -> Result<Out, TransactionError<E>>
    where
        E: core::error::Error + 'static,
        Decide: FnMut(&mut TxWorkspace<'_>) -> Result<Out, E>,
    {
        let Self {
            participants,
            mut calls,
            queues,
            lease_timeout,
            retries,
            ..
        } = self;
        placed_together(&participants)?;
        // The participants share one store, which has one layout.
        let layout = participants.iter().find_map(|placed| placed.layout.clone());
        if let Some(layout) = layout {
            layout.verify().await?;
        }
        let held = take_turns(participants, &mut calls, lease_timeout).await?;
        let out = TransactionRows {
            rows: WorkspaceRows::new(held.rows, queues),
            turns: held.turns,
        }
        .run(retries, |rows| decide(&mut TxWorkspace { rows }))
        .await?;
        // Every resident has taken its row back when its call ends.
        while calls.join_next().await.is_some() {}
        Ok(out)
    }
}

impl fmt::Debug for Transaction {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Transaction")
            .field("participants", &self.participants.len())
            .field("queues", &self.queues.len())
            .field("lease_timeout", &self.lease_timeout)
            .finish_non_exhaustive()
    }
}

/// Refuse participants that need not be on one node, before any of them is disturbed.
fn placed_together<E>(participants: &[Participant]) -> Result<(), TransactionError<E>>
where
    E: core::error::Error + 'static,
{
    let Some(first) = participants.first() else {
        return Ok(());
    };
    for other in participants {
        if !first.route.shares_store(&other.route) {
            return Err(TransactionError::DifferentStores);
        }
    }
    let mut shards = participants.iter().filter_map(|placed| placed.shard);
    if let Some(first) = shards.next()
        && let Some(second) = shards.find(|shard| *shard != first)
    {
        return Err(TransactionError::CrossShardUnsupported { first, second });
    }
    let mut groups = participants
        .iter()
        .filter_map(|placed| placed.group.as_ref());
    if let Some(first) = groups.next()
        && let Some(second) = groups.find(|group| *group != first)
    {
        return Err(TransactionError::CrossGroupUnsupported {
            first: first.clone(),
            second: second.clone(),
        });
    }
    Ok(())
}

/// The rows of every participant and the turns on them, both in row order.
struct HeldTurns {
    rows: Vec<WorkspaceRow>,
    turns: Vec<EntityTurnLease>,
}

/// Take one turn after the other in row order. A failure gives back those already taken.
async fn take_turns<E>(
    mut participants: Vec<Participant>,
    calls: &mut JoinSet<EndedCall>,
    lease_timeout: Duration,
) -> Result<HeldTurns, TransactionError<E>>
where
    E: core::error::Error + 'static,
{
    participants.sort_by(|left, right| left.name.order(&right.name));
    let mut awaited: Option<RowName> = None;
    let mut held = HeldTurns {
        rows: Vec::with_capacity(participants.len()),
        turns: Vec::with_capacity(participants.len()),
    };
    let taking = async {
        for participant in participants {
            awaited = Some(participant.name.clone());
            take_turn(participant, calls, &mut held).await?;
        }
        Ok::<(), LeaseRefusal>(())
    };
    match timeout(lease_timeout, taking).await {
        Ok(Ok(())) => Ok(held),
        Ok(Err(refusal)) => Err(TransactionError::from(refusal)),
        Err(_elapsed) => Err(awaited
            .map_or(TransactionError::Stopped, |RowName { table, key }| {
                TransactionError::LeaseTimeout { table, key }
            })),
    }
}

async fn take_turn(
    participant: Participant,
    calls: &mut JoinSet<EndedCall>,
    held: &mut HeldTurns,
) -> Result<(), LeaseRefusal> {
    let Participant {
        name,
        route,
        access,
        clock,
        go,
        turn: AwaitedTurn {
            granted,
            settlement,
        },
        ..
    } = participant;
    let _call_gone = go.send(());
    let Ok(TurnGrant { entry, seat }) = granted.await else {
        return Err(refusal_of(&name, calls).await);
    };
    held.turns.push(EntityTurnLease::new(settlement, seat));
    held.rows.push(WorkspaceRow {
        name,
        route,
        access,
        clock: Some(clock),
        stored: entry,
        change: RowChange::Keep,
    });
    Ok(())
}

/// Why the call of `name` ended without a turn.
async fn refusal_of(name: &RowName, calls: &mut JoinSet<EndedCall>) -> LeaseRefusal {
    while let Some(joined) = calls.join_next().await {
        match joined {
            Ok(EndedCall {
                name: ended,
                result: Err(refusal),
            }) if ended == *name => return refusal,
            Ok(_other_participant) => {}
            Err(lost) => return LeaseRefusal::Failed(SharedError::new(lost)),
        }
    }
    LeaseRefusal::Stopped
}

/// The entities of a [`Transaction`] while it decides. It sees its own writes.
pub struct TxWorkspace<'rows> {
    rows: &'rows mut WorkspaceRows,
}

impl TxWorkspace<'_> {
    /// The state of entity `id`, or `None` when it has none or it has expired.
    ///
    /// # Errors
    /// The transaction must have declared the entity, and its row must decode.
    pub fn get<M: DurableState>(
        &self,
        family: &StateEntities<M>,
        id: &M::Id,
    ) -> Result<Option<M>, WorkspaceError> {
        self.rows
            .get(&family.row_name(id))?
            .map(|row| decode_versioned(M::SCHEMA_VERSION, row.value))
            .transpose()
            .map_err(WorkspaceError::from)
    }

    /// Replace the state of entity `id`. It does not expire.
    ///
    /// # Errors
    /// The transaction must have declared the entity for writing, and the state must encode.
    pub fn put<M: DurableState>(
        &mut self,
        family: &StateEntities<M>,
        id: &M::Id,
        state: &M,
    ) -> Result<(), WorkspaceError> {
        self.write(&family.row_name(id), state, None)
    }

    /// Replace the state of entity `id` until `at`.
    ///
    /// # Errors
    /// As [`Self::put`].
    pub fn put_until<M: DurableState>(
        &mut self,
        family: &StateEntities<M>,
        id: &M::Id,
        state: &M,
        at: PersistentTimestamp,
    ) -> Result<(), WorkspaceError> {
        self.write(&family.row_name(id), state, Some(expiry_of(at)))
    }

    fn write<M: DurableState>(
        &mut self,
        name: &RowName,
        state: &M,
        expires_at: Option<ExpiryTick>,
    ) -> Result<(), WorkspaceError> {
        let value = encode_versioned(M::SCHEMA_VERSION, state).map_err(WorkspaceError::Encode)?;
        self.rows.change(name, RowChange::Put { value, expires_at })
    }

    /// Remove the state of entity `id`.
    ///
    /// # Errors
    /// The transaction must have declared the entity for writing.
    pub fn delete<M: DurableState>(
        &mut self,
        family: &StateEntities<M>,
        id: &M::Id,
    ) -> Result<(), WorkspaceError> {
        self.rows.change(&family.row_name(id), RowChange::Delete)
    }

    /// Enqueue or cancel a job in the same commit.
    ///
    /// # Errors
    /// The transaction must have declared the queue, and the payload must encode.
    pub fn enqueue<Q>(
        &mut self,
        queue: &JobQueue<Q>,
        change: JobChange<Q>,
    ) -> Result<(), WorkspaceError>
    where
        Q: JobQueueSchema<Payload: Serialize>,
    {
        self.rows.attach(queue, change)
    }
}

impl fmt::Debug for TxWorkspace<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TxWorkspace")
            .finish_non_exhaustive()
    }
}
