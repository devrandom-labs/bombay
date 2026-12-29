//! Follows the store's `$all` log for one saga and submits every reaction exactly once.

use core::any::Any;
use core::future::Future;
use core::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use core::pin::{Pin, pin};
use core::time::Duration;
use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, OnceLock};

use futures_util::{FutureExt, StreamExt};
use mnesis::Saga;
use mnesis_store::checkpoint::{
    CheckpointError, CheckpointHydrated, CheckpointMode, CheckpointRejection, CheckpointStore,
    CheckpointWrite,
};
use mnesis_store::inbox::AuthorityChange;
use mnesis_store::{
    PersistedEnvelope, RawEventStore, Step, Store, StoreError, StreamKey, Subscription,
};
use tokio::task::yield_now;

use crate::entity::Refusal;
use crate::entity::durable::InterruptedBy;
use crate::local::snapshot::{Snapshot, SnapshotWriter};

use super::super::aggregate::{EntityError, Handled, Uncertainty};
use super::super::entities::Entities;
use super::super::error_cause::SharedError;
use super::super::fault_escalation::{StoreAnswer, classify};
use super::super::follow::{DrainWindow, Paused, pause, store_backoff};
use super::super::ledger::{self, AdvanceError, InboxFailure, TransferError};
use super::super::namespace::StreamAddressing;
use super::super::projection::worker::panic_detail;
use super::super::retry::Backoff;
use super::super::{AuthorityError, Decision, Hosted, HostingEpoch, PrepareError, Resolution};
use super::cursor::{
    CURSOR_SCHEMA, CursorCounts, CursorKeys, reclaim_vacated_cursor, vacate_cursor,
};
use super::reaction::{ReactionContext, ReactionList, ReactionOrigin, Routed, Upstream};
use super::{DurableStoreBackend, SagaCursorStatus, SagaCursorView, SagaRef, SagaRefusalSummary};

/// How many ready log items one publication may cover.
const MAX_READY_BATCH: usize = 256;
/// How often a superseded cursor asks whether its successor gave the cursor up.
const STANDBY_POLL: Duration = Duration::from_millis(500);

/// The store position a cursor over `Backend` resumes from.
type PositionOf<Backend> = <Backend as RawEventStore>::AllPosition;

/// Next item polled from `Backend`'s `$all` subscription stream.
type NextLogItem<Backend> = Option<
    Result<
        Step<(PositionOf<Backend>, StreamKey, PersistedEnvelope)>,
        <Backend as RawEventStore>::Error,
    >,
>;

/// Which side a saga cursor failed on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CursorFailureOrigin {
    /// The store failed to read, wake or commit, or broke its ordering, ownership or
    /// receipt contract. The store family's fault policy applies.
    Store,
    /// An upstream event, the cursor's own checkpoint, or an event the saga decided could
    /// not be decoded or encoded. The store is healthy and shutdown stays clean.
    Codec,
    /// This process cannot drive the saga any further, although the store is healthy: an
    /// exhausted identity, a permanent misconfiguration, or a refusal no retry resolves.
    /// Shutdown is unclean.
    Local,
    /// A saga, correlator or codec callback panicked. The store is healthy and
    /// shutdown is unclean.
    Panic,
}

/// Why a saga cursor stopped, with its original cause.
#[derive(Debug)]
pub(crate) struct CursorFailure {
    pub(crate) origin: CursorFailureOrigin,
    pub(crate) cause: SharedError,
}

impl CursorFailure {
    fn new<Cause: core::error::Error + Send + Sync + 'static>(
        origin: CursorFailureOrigin,
        cause: Cause,
    ) -> Self {
        Self {
            origin,
            cause: SharedError::new(cause),
        }
    }

    pub(super) fn store<Cause: core::error::Error + Send + Sync + 'static>(cause: Cause) -> Self {
        Self::new(CursorFailureOrigin::Store, cause)
    }

    fn codec<Cause: core::error::Error + Send + Sync + 'static>(cause: Cause) -> Self {
        Self::new(CursorFailureOrigin::Codec, cause)
    }

    /// Keep a codec error that is shared already, without wrapping it again.
    const fn shared_codec(cause: SharedError) -> Self {
        Self {
            origin: CursorFailureOrigin::Codec,
            cause,
        }
    }

    fn panicked(payload: &(dyn Any + Send)) -> Self {
        Self::new(
            CursorFailureOrigin::Panic,
            CursorError::Panicked(panic_detail(payload)),
        )
    }
}

/// A failure Bombay itself detects while driving a saga cursor.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub(crate) enum CursorError {
    #[error("the store ended its subscription, which must stay open")]
    SubscriptionEnded,
    #[error("the store delivered a log position that did not increase")]
    PositionRegressed,
    #[error("the saga cursor counted more events than a `u64` counts")]
    CountOverflow,
    #[error("other owners kept advancing the saga cursor's ownership epoch during its claim")]
    OwnershipContended,
    #[error("the saga cursor's ownership epochs are exhausted")]
    OwnershipExhausted,
    #[error("the store answered the saga cursor's ownership claim with {returned:?}")]
    OwnershipClaimInvalid { returned: AuthorityChange },
    #[error("the saga cursor's ownership epoch regressed below the epoch it claimed")]
    OwnershipRegressed,
    #[error(
        "the saga cursor checkpoint was written under schema {stored}, which this version cannot read"
    )]
    UnknownSchema { stored: NonZeroU32 },
    #[error("a saga callback panicked: {}", .0.as_deref().unwrap_or("no message"))]
    Panicked(Option<Arc<str>>),
}

/// Why one pass over the log ended early.
enum Interruption {
    /// Another writer replaced the checkpoint under the same ownership epoch, or the store
    /// proved that it applied nothing.
    Reload,
    /// A later owner claimed the cursor.
    Superseded,
    /// The stop request arrived, and the log item in flight did not fail.
    Stopped,
    Failed(CursorFailure),
}

impl From<CursorFailure> for Interruption {
    fn from(failure: CursorFailure) -> Self {
        Self::Failed(failure)
    }
}

impl Interruption {
    /// Judge a bare store error by its provenance.
    fn of_store(cause: impl StoreError) -> Self {
        match classify(&cause) {
            StoreAnswer::Repeat => Self::Reload,
            StoreAnswer::Fault => CursorFailure::store(cause).into(),
        }
    }
}

/// What the store answered to one read of the checkpoint.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Loaded {
    Resumed,
    /// The store read nothing, for a passing cause.
    Refused,
}

/// How far [`SagaWorker::follow`] follows the log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowGoal {
    /// Return once the backlog is reacted to and checkpointed.
    LiveTail,
    /// Keep following until asked to stop.
    StopRequest,
}

/// Why [`SagaWorker::follow`] returned without a failure.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FollowEnd {
    ReachedLiveTail,
    StopRequested,
    /// A later owner holds the cursor, and this one was not asked to outlast it or was
    /// stopped while it waited.
    Superseded,
}

/// Why the cursor refused to react to an upstream event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RefusalKind {
    Unmapped,
    Rejected,
}

/// What the cursor did with one upstream event.
enum Disposition {
    Skipped,
    Processed,
    Refused { kind: RefusalKind, detail: Arc<str> },
}

/// The answer of one submission of a reaction.
enum Attempt {
    Settled(Disposition),
    /// The outcome is unknown or the Entity was not ready; the same reaction is submitted
    /// again and the store answers a committed one from its receipt.
    Resubmit,
    /// The Entity could not be hosted, and a settled instance was retired to make room;
    /// the same reaction is submitted again at once.
    SlotFreed,
    /// The Entity's writer was fenced; ownership decides whether to resubmit.
    Fenced,
}

/// The saga instances this cursor hosted and settled, longest unused first.
///
/// Every reaction hosts its instance, and nothing else retires one unless the family
/// passivates idle instances. The cursor therefore retires settled ones itself when the
/// family is full.
struct SettledInstances<Id> {
    ids: VecDeque<Id>,
    limit: NonZeroUsize,
}

impl<Id: Eq> SettledInstances<Id> {
    const fn new(limit: NonZeroUsize) -> Self {
        Self {
            ids: VecDeque::new(),
            limit,
        }
    }

    /// Record `id` as the most recently used. Returns the instance to retire once more
    /// are tracked than the family can host: forgetting it could strand its slot.
    #[must_use]
    fn settle(&mut self, id: Id) -> Option<Id> {
        if let Some(index) = self.ids.iter().rposition(|settled| *settled == id) {
            drop(self.ids.remove(index));
        }
        self.ids.push_back(id);
        if self.ids.len() > self.limit.get() {
            self.ids.pop_front()
        } else {
            None
        }
    }

    /// Stop tracking the longest unused instance other than `kept`.
    fn take_oldest_except(&mut self, kept: &Id) -> Option<Id> {
        let index = self.ids.iter().position(|settled| settled != kept)?;
        self.ids.remove(index)
    }
}

/// Everything a saga cursor needs to claim, load and follow its log.
pub(crate) struct SagaSource<S: Saga + Hosted, Backend, Codec, Reactions, Correlator> {
    pub(crate) store: Store<Backend>,
    pub(crate) codec: Arc<Codec>,
    pub(crate) entities: Entities<S>,
    pub(crate) reactions: Reactions,
    /// Each reaction arm's resolved stream partition, in the arms' own order.
    pub(crate) partitions: Vec<StreamAddressing>,
    pub(crate) correlator: Correlator,
    pub(crate) keys: CursorKeys,
    pub(crate) checkpoint_every: NonZeroU64,
    /// How many instances the saga's Entity family hosts at once.
    pub(crate) residents: NonZeroUsize,
    /// How long the item in flight and the final checkpoint may take after a stop request.
    pub(crate) drain: DrainWindow,
}

/// Shares what a cursor publishes with its [`SagaRef`]s.
struct Publication {
    writer: SnapshotWriter<SagaCursorView>,
    failure: Arc<OnceLock<SharedError>>,
}

/// One saga cursor: its ownership epoch, its checkpoint and what it published.
pub(crate) struct SagaWorker<S: Saga + Hosted, Backend, Codec, Reactions, Correlator>
where
    Backend: DurableStoreBackend,
{
    source: SagaSource<S, Backend, Codec, Reactions, Correlator>,
    settled: SettledInstances<S::Id>,
    /// The ownership epoch this cursor claimed at startup.
    epoch: HostingEpoch,
    /// The checkpoint revision the next write replaces.
    revision: Option<NonZeroU64>,
    /// The last upstream position this cursor settled.
    position: Option<PositionOf<Backend>>,
    /// The position the stored checkpoint covers.
    flushed: Option<PositionOf<Backend>>,
    counts: CursorCounts,
    last_refusal: Option<SagaRefusalSummary>,
    status: SagaCursorStatus,
    /// The published view lacks settled events.
    unpublished: bool,
    /// Events left before the next cadence checkpoint.
    until_checkpoint: NonZeroU64,
    /// The pause before the next reload; a written checkpoint resets it.
    backoff: Backoff,
    publication: Publication,
}

impl<S, Backend, Codec, Reactions, Correlator> SagaWorker<S, Backend, Codec, Reactions, Correlator>
where
    S: Saga + Hosted,
    Backend: DurableStoreBackend,
    Codec: Send + Sync + 'static,
    Reactions: ReactionList<S, Codec, Correlator>,
    Correlator: Send + Sync + 'static,
{
    /// Load the checkpoint of the cursor claimed at `epoch`, cancelling promptly if `stop`
    /// resolves first.
    pub(crate) async fn open<Stop: Future<Output = ()> + Send>(
        source: SagaSource<S, Backend, Codec, Reactions, Correlator>,
        epoch: HostingEpoch,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Option<Self>, CursorFailure> {
        let Snapshot { writer, .. } = Snapshot::new(SagaCursorView {
            status: SagaCursorStatus::CatchingUp,
            processed_count: 0,
            rejected_count: 0,
            unmapped_correlation_count: 0,
            last_refusal: None,
        });
        let mut worker = Self {
            until_checkpoint: source.checkpoint_every,
            settled: SettledInstances::new(source.residents),
            source,
            epoch,
            revision: None,
            position: None,
            flushed: None,
            counts: CursorCounts::default(),
            last_refusal: None,
            status: SagaCursorStatus::CatchingUp,
            unpublished: false,
            backoff: store_backoff(),
            publication: Publication {
                writer,
                failure: Arc::new(OnceLock::new()),
            },
        };
        let loaded = tokio::select! {
            biased;
            () = stop.as_mut() => return Ok(None),
            loaded = worker.load() => loaded?,
        };
        if loaded == Loaded::Refused && worker.reload(stop).await? == Paused::StopRequested {
            return Ok(None);
        }
        worker.publish();
        Ok(Some(worker))
    }

    pub(crate) fn reader(&self) -> SagaRef<S> {
        SagaRef {
            entities: self.source.entities.read_only(),
            cursor: self.publication.writer.reader(),
            failure: Arc::clone(&self.publication.failure),
        }
    }

    /// Follow the log to `goal`. `stop` ends it early, after a final checkpoint.
    pub(crate) async fn follow<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, CursorFailure> {
        let followed = AssertUnwindSafe(self.follow_through_reloads(goal, stop))
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| Err(CursorFailure::panicked(&*payload)));
        match &followed {
            Ok(FollowEnd::Superseded) => {
                self.status = SagaCursorStatus::Superseded;
                self.publish();
            }
            Ok(FollowEnd::StopRequested) => self.vacate().await,
            Ok(FollowEnd::ReachedLiveTail) => {}
            Err(failure) => {
                // Whoever reads the status also finds the cause: record it first.
                let _first_cause_stays = self.publication.failure.set(failure.cause.clone());
                self.status = SagaCursorStatus::Failed;
                self.publish();
            }
        }
        followed
    }

    async fn follow_through_reloads<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, CursorFailure> {
        loop {
            // A later owner holds the cursor: reacting again would race that owner's reactions.
            if self.status == SagaCursorStatus::Superseded {
                if goal == FollowGoal::LiveTail {
                    return Ok(FollowEnd::Superseded);
                }
                if let Some(end) = self.stand_by(stop.as_mut()).await? {
                    return Ok(end);
                }
            } else {
                match self.follow_once(goal, stop.as_mut()).await {
                    Ok(end) => return Ok(end),
                    Err(Interruption::Failed(failure)) => return Err(failure),
                    Err(Interruption::Superseded) => {
                        self.status = SagaCursorStatus::Superseded;
                        self.publish();
                        continue;
                    }
                    // The subscription is closed by now: a read it left pending could
                    // otherwise be handed the store's lock while the final checkpoint waits
                    // behind it.
                    Err(Interruption::Stopped) => return self.stop().await,
                    Err(Interruption::Reload) => {}
                }
            }
            if self.reload(stop.as_mut()).await? == Paused::StopRequested {
                return Ok(FollowEnd::StopRequested);
            }
            self.publish();
        }
    }

    /// Wait until the owner that took the cursor over gives it up, then claim it back.
    ///
    /// Returns why this cursor ended instead, once `stop` resolves. An owner that ended
    /// without giving the cursor up keeps it until another process claims it.
    async fn stand_by<Stop: Future<Output = ()> + Send>(
        &mut self,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Option<FollowEnd>, CursorFailure> {
        loop {
            let reclaimed = {
                let claim = reclaim_vacated_cursor(&self.source.store, &self.source.keys.lock);
                let mut claim = pin!(claim);
                tokio::select! {
                    biased;
                    reclaimed = claim.as_mut() => reclaimed?,
                    () = stop.as_mut() => {
                        // A claim in flight may still win, and is then given up again.
                        return Ok(Some(match self.source.drain.finish(claim).await.transpose()? {
                            Some(Some(epoch)) => {
                                self.epoch = epoch;
                                FollowEnd::StopRequested
                            }
                            Some(None) | None => FollowEnd::Superseded,
                        }));
                    }
                }
            };
            if let Some(epoch) = reclaimed {
                self.epoch = epoch;
                self.status = SagaCursorStatus::CatchingUp;
                self.backoff.succeeded();
                return Ok(None);
            }
            tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(Some(FollowEnd::Superseded)),
                () = tokio::time::sleep(STANDBY_POLL) => {}
            }
        }
    }

    /// Let a superseded cursor take over from this one, which stops. A store that does not
    /// record it within the drain window only keeps that cursor waiting.
    async fn vacate(&self) {
        let vacating = vacate_cursor(&self.source.store, &self.source.keys.lock, self.epoch);
        let _recorded = self.source.drain.finish(vacating).await;
    }

    /// Pause, then load the checkpoint, until the store answers or `stop` resolves.
    async fn reload<Stop: Future<Output = ()> + Send>(
        &mut self,
        mut stop: Pin<&mut Stop>,
    ) -> Result<Paused, CursorFailure> {
        loop {
            if pause(&mut self.backoff, stop.as_mut()).await == Paused::StopRequested {
                return Ok(Paused::StopRequested);
            }
            let loaded = tokio::select! {
                biased;
                () = stop.as_mut() => return Ok(Paused::StopRequested),
                loaded = self.load() => loaded?,
            };
            if loaded == Loaded::Resumed {
                return Ok(Paused::Elapsed);
            }
        }
    }

    /// Follow one subscription, opened after the last settled position.
    async fn follow_once<Stop: Future<Output = ()> + Send>(
        &mut self,
        goal: FollowGoal,
        mut stop: Pin<&mut Stop>,
    ) -> Result<FollowEnd, Interruption> {
        let log = Subscription::new(&self.source.store)
            .subscribe_all(self.position)
            .map_err(Interruption::of_store)?;
        let mut log = pin!(log);
        loop {
            let first = tokio::select! {
                biased;
                () = stop.as_mut() => return Err(Interruption::Stopped),
                item = log.next() => item,
            };
            let mut stepped = self.step_until_stopped(first, stop.as_mut()).await;
            let mut drained = 1;
            while stepped.is_ok() && drained < MAX_READY_BATCH {
                let Some(ready_item) = log.next().now_or_never() else {
                    break;
                };
                stepped = self.step_until_stopped(ready_item, stop.as_mut()).await;
                drained += 1;
            }
            stepped?;
            self.publish_settled();
            if self.status == SagaCursorStatus::Active && goal == FollowGoal::LiveTail {
                return Ok(FollowEnd::ReachedLiveTail);
            }
            yield_now().await;
        }
    }

    /// Step through one log item, giving an unanswered store the drain window once `stop`
    /// resolves.
    ///
    /// The window keeps the cause of a store fault that itself requested the stop. The step
    /// may be dropped at any await: a reaction still in flight is answered from its receipt
    /// by the next owner, and a checkpoint still in flight conflicts with the final one.
    async fn step_until_stopped<Stop: Future<Output = ()> + Send>(
        &mut self,
        item: NextLogItem<Backend>,
        stop: Pin<&mut Stop>,
    ) -> Result<(), Interruption> {
        let drain = self.source.drain.clone();
        let mut in_flight = pin!(self.step_log_item(item));
        tokio::select! {
            biased;
            stepped = in_flight.as_mut() => return stepped,
            () = stop => {}
        }
        match drain.finish(in_flight).await {
            // `stop` has resolved, so nothing may wait on it again, as a reload would.
            Some(Ok(()) | Err(Interruption::Reload)) | None => Err(Interruption::Stopped),
            Some(Err(interrupted)) => Err(interrupted),
        }
    }

    async fn step_log_item(&mut self, item: NextLogItem<Backend>) -> Result<(), Interruption> {
        let Some(delivered) = item else {
            return Err(CursorFailure::store(CursorError::SubscriptionEnded).into());
        };
        match delivered.map_err(Interruption::of_store)? {
            Step::Event((position, stream, envelope)) => {
                self.observe(position, &stream, &envelope).await
            }
            Step::CaughtUp => self.catch_up().await,
        }
    }

    /// React to or skip one event, then checkpoint when the cadence is due.
    async fn observe(
        &mut self,
        position: PositionOf<Backend>,
        stream: &StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<(), Interruption> {
        if self.position.is_some_and(|settled| position <= settled) {
            return Err(CursorFailure::store(CursorError::PositionRegressed).into());
        }
        let disposition = self.settle(stream, envelope).await?;
        self.position = Some(position);
        match disposition {
            Disposition::Skipped => self.count_toward_checkpoint().await,
            Disposition::Processed => {
                self.counts.processed = counted(self.counts.processed)?;
                self.unpublished = true;
                self.count_toward_checkpoint().await
            }
            Disposition::Refused { kind, detail } => {
                let count = match kind {
                    RefusalKind::Unmapped => &mut self.counts.unmapped,
                    RefusalKind::Rejected => &mut self.counts.rejected,
                };
                *count = counted(*count)?;
                self.last_refusal = Some(SagaRefusalSummary {
                    origin_stream: stream.clone(),
                    origin_version: envelope.version(),
                    detail,
                });
                // A refusal leaves no receipt on the saga's stream, so only the checkpoint
                // keeps a restart from deciding it again. Publish it once it is durable.
                self.write_checkpoint().await?;
                self.publish();
                Ok(())
            }
        }
    }

    /// Submit the reaction to one event until the store settles it.
    async fn settle(
        &mut self,
        stream: &StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<Disposition, Interruption> {
        let mut backoff = store_backoff();
        loop {
            match self.attempt(stream, envelope).await? {
                Attempt::Settled(disposition) => return Ok(disposition),
                // Each freed slot stops tracking an instance, so this cannot spin.
                Attempt::SlotFreed => continue,
                Attempt::Resubmit => {}
                Attempt::Fenced => self.verify_ownership().await?,
            }
            tokio::time::sleep(backoff.failed()).await;
        }
    }

    async fn attempt(
        &mut self,
        stream: &StreamKey,
        envelope: &PersistedEnvelope,
    ) -> Result<Attempt, Interruption> {
        let context = ReactionContext {
            codec: &*self.source.codec,
            correlator: &self.source.correlator,
        };
        let upstream = Upstream { stream, envelope };
        let routed = self
            .source
            .reactions
            .route(&context, &self.source.partitions, &upstream)
            .map_err(CursorFailure::shared_codec)?;
        let (id, command) = match routed {
            Routed::Skipped => return Ok(Attempt::Settled(Disposition::Skipped)),
            Routed::Unmapped { detail } => {
                return Ok(Attempt::Settled(Disposition::Refused {
                    kind: RefusalKind::Unmapped,
                    detail,
                }));
            }
            Routed::Reaction { id, command } => (id, command),
        };
        // A superseded owner never decides: the new owner reacts to this event, and a second
        // decision would run the saga's reaction twice even though only one commits.
        self.verify_ownership().await?;
        let origin = ReactionOrigin::of(stream, envelope);
        let instance = self.source.entities.get(id.clone());
        let answer = instance.react(origin, command).await;
        // The directory reports a full family as unavailable, like any failed activation.
        if matches!(answer, Err(EntityError::Refused(Refusal::Unavailable))) {
            return Ok(if self.free_slot(&id).await {
                Attempt::SlotFreed
            } else {
                Attempt::Resubmit
            });
        }
        let attempt = answered(answer)?;
        if matches!(attempt, Attempt::Settled(_))
            && let Some(surplus) = self.settled.settle(id)
        {
            let _already_inactive = self.source.entities.retire(&surplus).await;
        }
        Ok(attempt)
    }

    /// Retire the longest unused settled instance other than `wanted`, falling back to
    /// any other resident (such as one hosted only by a `SagaRef` read) so the cursor
    /// never stalls on capacity.
    async fn free_slot(&mut self, wanted: &S::Id) -> bool {
        while let Some(oldest) = self.settled.take_oldest_except(wanted) {
            if self.source.entities.retire(&oldest).await.is_ok() {
                return true;
            }
        }
        self.source.entities.retire_any_except(wanted).await
    }

    /// The backlog is drained: checkpoint it before anyone reads the cursor as active.
    async fn catch_up(&mut self) -> Result<(), Interruption> {
        if self.status == SagaCursorStatus::CatchingUp {
            self.write_checkpoint().await?;
            self.status = SagaCursorStatus::Active;
            self.unpublished = true;
        }
        Ok(())
    }

    async fn count_toward_checkpoint(&mut self) -> Result<(), Interruption> {
        match self
            .until_checkpoint
            .get()
            .checked_sub(1)
            .and_then(NonZeroU64::new)
        {
            Some(left) => {
                self.until_checkpoint = left;
                Ok(())
            }
            None => self.write_checkpoint().await,
        }
    }

    /// Store the settled position and counts, unless the checkpoint already covers them.
    ///
    /// Ownership is read before the write, so a superseded owner stops without replacing
    /// the new owner's checkpoint even when no reaction of its own was fenced.
    async fn write_checkpoint(&mut self) -> Result<(), Interruption> {
        self.until_checkpoint = self.source.checkpoint_every;
        let Some(position) = self
            .position
            .filter(|settled| Some(*settled) != self.flushed)
        else {
            return Ok(());
        };
        self.verify_ownership().await?;
        let state = self.counts.encode();
        let write = CheckpointWrite {
            expected: self.revision,
            schema_version: CURSOR_SCHEMA,
            position,
            state: &state,
            mode: CheckpointMode::Advance,
        };
        let committed = CheckpointStore::<Vec<u8>, PositionOf<Backend>>::commit_checkpoint(
            self.source.store.raw(),
            &self.source.keys.checkpoint,
            write,
        )
        .await;
        match committed {
            Ok(revision) => {
                self.revision = Some(revision);
                self.flushed = Some(position);
                self.backoff.succeeded();
                Ok(())
            }
            Err(CheckpointError::Rejected(CheckpointRejection::Conflict { .. })) => {
                self.verify_ownership().await?;
                Err(Interruption::Reload)
            }
            Err(CheckpointError::NotApplied(_)) => Err(Interruption::Reload),
            Err(CheckpointError::Store(cause)) => Err(Interruption::of_store(cause)),
            Err(other) => Err(CursorFailure::store(other).into()),
        }
    }

    /// Stop with `Superseded` once a later owner holds the cursor's ownership epoch.
    async fn verify_ownership(&self) -> Result<(), Interruption> {
        let read = ledger::read_policy(self.source.store.raw(), &self.source.keys.lock, None)
            .await
            .map_err(|failure| match failure {
                InboxFailure::NotApplied(_) => Interruption::Reload,
                InboxFailure::Store(cause) => CursorFailure {
                    origin: CursorFailureOrigin::Store,
                    cause,
                }
                .into(),
            })?;
        let claimed = self.epoch.get();
        match read.epoch {
            Some(current) if current == claimed => Ok(()),
            Some(current) if current > claimed => Err(Interruption::Superseded),
            Some(_) | None => Err(CursorFailure::store(CursorError::OwnershipRegressed).into()),
        }
    }

    /// Load the stored checkpoint and resume from it.
    async fn load(&mut self) -> Result<Loaded, CursorFailure> {
        let hydrated = CheckpointStore::<Vec<u8>, PositionOf<Backend>>::hydrate_checkpoint(
            self.source.store.raw(),
            &self.source.keys.checkpoint,
            CURSOR_SCHEMA,
        )
        .await;
        let hydrated = match hydrated {
            Ok(hydrated) => hydrated,
            Err(cause) => {
                return match classify(&cause) {
                    StoreAnswer::Repeat => Ok(Loaded::Refused),
                    StoreAnswer::Fault => Err(CursorFailure::store(cause)),
                };
            }
        };
        match hydrated {
            CheckpointHydrated::Absent => {
                self.revision = None;
                self.position = None;
                self.counts = CursorCounts::default();
            }
            CheckpointHydrated::Found {
                revision,
                position,
                state,
            } => {
                self.counts = CursorCounts::decode(&state).map_err(CursorFailure::codec)?;
                self.revision = Some(revision);
                self.position = Some(position);
            }
            CheckpointHydrated::Stale { stored_schema, .. } => {
                return Err(CursorFailure::codec(CursorError::UnknownSchema {
                    stored: stored_schema,
                }));
            }
        }
        self.flushed = self.position;
        self.until_checkpoint = self.source.checkpoint_every;
        Ok(Loaded::Resumed)
    }

    /// Write the final checkpoint. When another writer replaced it, that writer's
    /// checkpoint stands and the next start resumes from it. When the store does not
    /// answer within the drain window, the next start resumes from the last checkpoint and
    /// answers the events after it from their receipts.
    async fn stop(&mut self) -> Result<FollowEnd, CursorFailure> {
        self.publish_settled();
        let drain = self.source.drain.clone();
        match drain.finish(self.write_checkpoint()).await {
            Some(Ok(()) | Err(Interruption::Reload | Interruption::Stopped)) | None => {
                Ok(FollowEnd::StopRequested)
            }
            Some(Err(Interruption::Superseded)) => Ok(FollowEnd::Superseded),
            Some(Err(Interruption::Failed(failure))) => Err(failure),
        }
    }

    fn publish_settled(&mut self) {
        if self.unpublished {
            self.publish();
        }
    }

    fn publish(&mut self) {
        self.publication.writer.publish(SagaCursorView {
            status: self.status,
            processed_count: self.counts.processed,
            rejected_count: self.counts.rejected,
            unmapped_correlation_count: self.counts.unmapped,
            last_refusal: self.last_refusal.clone(),
        });
        self.unpublished = false;
    }
}

fn counted(count: u64) -> Result<u64, CursorFailure> {
    count
        .checked_add(1)
        .ok_or_else(|| CursorFailure::new(CursorFailureOrigin::Local, CursorError::CountOverflow))
}

/// Classify the saga Entity's answer to one submitted reaction.
fn answered<S: Saga + Hosted>(
    answer: Result<Handled<S::State, S::Error>, EntityError<S>>,
) -> Result<Attempt, CursorFailure> {
    match answer {
        Ok(Handled::Decided(Decision::Rejected(rejection))) => {
            Ok(Attempt::Settled(Disposition::Refused {
                kind: RefusalKind::Rejected,
                detail: Arc::from(rejection.to_string()),
            }))
        }
        Ok(Handled::Decided(Decision::Changed(_) | Decision::NoOp(_)) | Handled::Recorded(_)) => {
            Ok(Attempt::Settled(Disposition::Processed))
        }
        Err(
            EntityError::Interrupted(InterruptedBy::Panic(panic))
            | EntityError::UncertainReaction {
                cause: Uncertainty::Interrupted(InterruptedBy::Panic(panic)),
                ..
            },
        ) => Err(panic.inspect(CursorFailure::panicked)),
        Err(
            EntityError::UncertainReaction { .. }
            | EntityError::Busy
            | EntityError::Refused(_)
            | EntityError::Declined
            | EntityError::Interrupted(_)
            | EntityError::NotApplied(_)
            | EntityError::Advance(AdvanceError::NotApplied(_)),
        ) => Ok(Attempt::Resubmit),
        Err(EntityError::Store(resolution)) => stopped(*resolution),
        Err(fault @ (EntityError::ReceiptMismatch { .. } | EntityError::StorePoisoned)) => {
            Err(CursorFailure::store(fault))
        }
        Err(EntityError::Advance(cause)) if cause.is_fatal_store_fault() => {
            Err(CursorFailure::store(EntityError::<S>::Advance(cause)))
        }
        Err(refused) => Err(CursorFailure::new(CursorFailureOrigin::Local, refused)),
    }
}

/// Classify the store evidence that stopped one submitted reaction.
fn stopped<S: Saga + Hosted>(resolution: Resolution<S>) -> Result<Attempt, CursorFailure> {
    let origin = match resolution {
        Resolution::Conflict { .. }
        | Resolution::PolicyChanged { .. }
        | Resolution::NotApplied(_) => {
            return Ok(Attempt::Resubmit);
        }
        Resolution::Prepare(PrepareError::Event(cause)) => {
            return Err(CursorFailure::shared_codec(cause));
        }
        Resolution::Authority(ref refusal) => match permanent_refusal(refusal) {
            Some(origin) => origin,
            None => return Ok(Attempt::Fenced),
        },
        ref fault if fault.is_fatal_store_fault() => CursorFailureOrigin::Store,
        _ => CursorFailureOrigin::Local,
    };
    let stopped = EntityError::<S>::Store(Box::new(resolution));
    Err(CursorFailure::new(origin, stopped))
}

/// Where an authority refusal stops the cursor for good, or `None` when the cursor's own
/// ownership decides whether to submit the reaction again.
const fn permanent_refusal(refusal: &AuthorityError) -> Option<CursorFailureOrigin> {
    match refusal {
        AuthorityError::Stale { .. }
        | AuthorityError::Blocked { .. }
        | AuthorityError::WrongPrior { .. }
        | AuthorityError::Reserve(_)
        | AuthorityError::Confirm { .. }
        | AuthorityError::Observe(_)
        | AuthorityError::PlacementMap(_)
        | AuthorityError::Shard(_)
        | AuthorityError::Transfer {
            cause:
                TransferError::NotApplied(_)
                | TransferError::Mismatch { .. }
                | TransferError::Uncertain(_),
            ..
        } => None,
        AuthorityError::EpochRegressed { .. }
        | AuthorityError::Transfer {
            cause: TransferError::Exhausted | TransferError::Invalid { .. },
            ..
        } => Some(CursorFailureOrigin::Store),
        AuthorityError::MissingHostIdentity
        | AuthorityError::WrongDeployment { .. }
        | AuthorityError::WrongScope { .. }
        | AuthorityError::WrongTarget { .. }
        | AuthorityError::WrongFamily { .. }
        | AuthorityError::WrongClaim { .. }
        | AuthorityError::Scope(_) => Some(CursorFailureOrigin::Local),
    }
}

#[cfg(test)]
mod tests {
    use core::num::{NonZeroU64, NonZeroUsize};

    use mnesis_store::inbox::AuthorityChange;

    use super::{
        AuthorityError, CursorFailureOrigin, HostingEpoch, SettledInstances, TransferError,
        permanent_refusal,
    };

    const TWO: NonZeroUsize = NonZeroUsize::new(2).expect("two is nonzero");

    #[test]
    fn the_longest_unused_instance_leaves_first_and_never_the_wanted_one() {
        let mut settled = SettledInstances::new(TWO);
        assert_eq!(settled.settle("a"), None);
        assert_eq!(settled.settle("b"), None);
        assert_eq!(settled.settle("a"), None);
        assert_eq!(settled.take_oldest_except(&"b"), Some("a"));
        assert_eq!(settled.take_oldest_except(&"b"), None);
        assert_eq!(settled.take_oldest_except(&"c"), Some("b"));
        assert_eq!(settled.take_oldest_except(&"c"), None);
    }

    #[test]
    fn an_instance_beyond_the_limit_is_returned_for_retirement() {
        let mut settled = SettledInstances::new(TWO);
        assert_eq!(settled.settle("a"), None);
        assert_eq!(settled.settle("b"), None);
        assert_eq!(settled.settle("c"), Some("a"));
        assert_eq!(settled.settle("b"), None);
        assert_eq!(settled.settle("d"), Some("c"));
    }

    #[test]
    fn a_refusal_is_permanent_unless_ownership_can_still_decide_it() {
        let offered = HostingEpoch::new(NonZeroU64::MIN);
        let transfer = |cause| AuthorityError::Transfer {
            prior: None,
            reservation: None,
            cause,
        };
        let refusals = [
            (
                AuthorityError::Stale {
                    offered,
                    current: None,
                },
                None,
            ),
            (transfer(TransferError::Mismatch { current: None }), None),
            (
                AuthorityError::EpochRegressed {
                    offered,
                    current: None,
                },
                Some(CursorFailureOrigin::Store),
            ),
            (
                transfer(TransferError::Exhausted),
                Some(CursorFailureOrigin::Store),
            ),
            (
                transfer(TransferError::Invalid {
                    returned: AuthorityChange::Exhausted,
                }),
                Some(CursorFailureOrigin::Store),
            ),
            (
                AuthorityError::MissingHostIdentity,
                Some(CursorFailureOrigin::Local),
            ),
        ];
        for (refusal, expected) in refusals {
            assert_eq!(permanent_refusal(&refusal), expected, "{refusal:?}");
        }
    }
}
