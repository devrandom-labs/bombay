//! Compact `O(1)` progress snapshots and MVCC-safe `SinkRef::catch_up` barriers.

use core::any::type_name;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;
use std::sync::{Arc, OnceLock};

use mnesis::Version;
use mnesis_store::{AllWatermarkStore, Store, StreamKey};
use tokio::sync::{mpsc, oneshot};

use crate::durable::error_cause::SharedError;
use crate::durable::fault_escalation::{StoreAnswer, classify};
use crate::durable::projection::ProjectionStatus;
use crate::durable::projection::worker::ProjectionFailure;
use crate::local::snapshot::{Snapshot, SnapshotReader, SnapshotWriter};

const CATCH_UP_CHANNEL_CAPACITY: usize = 64;
const MAX_CATCH_UP_WAITERS: usize = 1024;

#[derive(Debug, thiserror::Error)]
#[error("projection sink catch-up waiter table reached capacity ({limit})")]
struct CatchUpWaitersFull {
    limit: usize,
}

/// One decoded `$all` event delivered to a [`TableProjector`](crate::durable::TableProjector)
/// or [`ProjectionSink`](super::ProjectionSink).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedEvent<E> {
    /// Stream key on which the event was persisted.
    pub stream: StreamKey,
    /// Monotonic 1-based stream version of the event.
    pub version: Version,
    /// Canonical event-type tag carried on the persisted envelope.
    pub event_type: Box<str>,
    /// Decoded domain event value.
    pub event: E,
}

/// Compact `O(1)` in-memory watermark published by a [`TableProjector`](crate::durable::TableProjector)
/// or [`ProjectionSink`](super::ProjectionSink).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProjectionProgress {
    /// Current lifecycle status relative to the `$all` event log.
    pub status: ProjectionStatus,
    /// Total accepted events durably applied by this process since startup.
    pub applied_events: u64,
    /// Total event batches durably committed by this process since startup.
    pub applied_batches: u64,
}

/// Why [`SinkRef::catch_up`] could not confirm causal read-your-own-writes.
#[derive(Debug, thiserror::Error)]
pub enum SinkCatchUpError {
    /// The projection or sink failed; its original cause is returned.
    #[error("projection sink failed: {0}")]
    Failed(#[source] SharedError),
    /// The projection or sink did not reach the readable `$all` head within `0`.
    #[error("projection sink catch-up timed out after {0:?}")]
    Timeout(Duration),
    /// The projection or sink stopped before reaching the readable `$all` head.
    #[error("projection sink stopped before catching up")]
    Stopped,
}

pub(crate) type CatchUpReply = oneshot::Sender<Result<ProjectionProgress, SharedError>>;

/// Cloneable, lock-free reader and causal catch-up handle for a hosted
/// [`TableProjector`](crate::durable::TableProjector) or [`ProjectionSink`](super::ProjectionSink).
pub struct SinkRef<S> {
    reader: SnapshotReader<ProjectionProgress>,
    failure: Arc<OnceLock<SharedError>>,
    catch_up_tx: mpsc::Sender<CatchUpReply>,
    _sink: PhantomData<fn() -> S>,
}

impl<S> Clone for SinkRef<S> {
    fn clone(&self) -> Self {
        Self {
            reader: self.reader.clone(),
            failure: Arc::clone(&self.failure),
            catch_up_tx: self.catch_up_tx.clone(),
            _sink: PhantomData,
        }
    }
}

impl<S> fmt::Debug for SinkRef<S> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let progress = self.progress();
        formatter
            .debug_struct("SinkRef")
            .field("sink", &type_name::<S>())
            .field("status", &progress.status)
            .field("applied_events", &progress.applied_events)
            .field("applied_batches", &progress.applied_batches)
            .finish_non_exhaustive()
    }
}

impl<S> SinkRef<S> {
    pub(crate) const fn new(
        reader: SnapshotReader<ProjectionProgress>,
        failure: Arc<OnceLock<SharedError>>,
        catch_up_tx: mpsc::Sender<CatchUpReply>,
    ) -> Self {
        Self {
            reader,
            failure,
            catch_up_tx,
            _sink: PhantomData,
        }
    }

    /// The latest published [`ProjectionProgress`] watermark.
    #[must_use]
    pub fn progress(&self) -> ProjectionProgress {
        self.reader.with(|progress| *progress)
    }

    /// The latest published [`ProjectionStatus`].
    #[must_use]
    pub fn status(&self) -> ProjectionStatus {
        self.reader.with(|progress| progress.status)
    }

    /// Why the projection or sink entered [`ProjectionStatus::Failed`], if it did.
    #[must_use]
    pub fn failure(&self) -> Option<SharedError> {
        self.failure.get().cloned()
    }

    /// Wait up to `timeout` until this projection or sink has durably processed
    /// every `$all` event committed before this call (`AllWatermarkStore::await_readable_head`).
    ///
    /// # Errors
    /// Returns [`SinkCatchUpError::Failed`] if the worker failed,
    /// [`SinkCatchUpError::Timeout`] if `timeout` elapsed first, or
    /// [`SinkCatchUpError::Stopped`] if the application shut down first.
    pub async fn catch_up(
        &self,
        timeout: Duration,
    ) -> Result<ProjectionProgress, SinkCatchUpError> {
        if let Some(cause) = self.failure() {
            return Err(SinkCatchUpError::Failed(cause));
        }
        let wait = async {
            let (reply_tx, reply_rx) = oneshot::channel();
            if self.catch_up_tx.send(reply_tx).await.is_err() {
                return match self.failure() {
                    Some(cause) => Err(SinkCatchUpError::Failed(cause)),
                    None => Err(SinkCatchUpError::Stopped),
                };
            }
            match reply_rx.await {
                Ok(Ok(progress)) => Ok(progress),
                Ok(Err(cause)) => Err(SinkCatchUpError::Failed(cause)),
                Err(_closed) => match self.failure() {
                    Some(cause) => Err(SinkCatchUpError::Failed(cause)),
                    None => Err(SinkCatchUpError::Stopped),
                },
            }
        };
        tokio::time::timeout(timeout, wait)
            .await
            .unwrap_or(Err(SinkCatchUpError::Timeout(timeout)))
    }
}

struct PendingWaiter<Pos> {
    target: Pos,
    reply: CatchUpReply,
}

/// Shared MVCC-safe `SinkRef::catch_up` publication and waiter coordinator for
/// `ProjectionSinkWorker` and `TableFollower`.
pub(crate) struct SinkPublication<Pos> {
    writer: SnapshotWriter<ProjectionProgress>,
    failure: Arc<OnceLock<SharedError>>,
    catch_up_tx: mpsc::Sender<CatchUpReply>,
    pub(crate) catch_up_rx: mpsc::Receiver<CatchUpReply>,
    waiters: Vec<PendingWaiter<Pos>>,
}

impl<Pos: Clone + Ord> SinkPublication<Pos> {
    pub(crate) fn new() -> Self {
        let Snapshot { writer, .. } = Snapshot::new(ProjectionProgress {
            status: ProjectionStatus::CatchingUp,
            applied_events: 0,
            applied_batches: 0,
        });
        let (catch_up_tx, catch_up_rx) = mpsc::channel(CATCH_UP_CHANNEL_CAPACITY);
        Self {
            writer,
            failure: Arc::new(OnceLock::new()),
            catch_up_tx,
            catch_up_rx,
            waiters: Vec::new(),
        }
    }

    pub(crate) fn sink_ref<S>(&self) -> SinkRef<S> {
        SinkRef::new(
            self.writer.reader(),
            Arc::clone(&self.failure),
            self.catch_up_tx.clone(),
        )
    }

    pub(crate) fn publish(&self, progress: ProjectionProgress) {
        self.writer.publish(progress);
    }

    pub(crate) fn fail(&mut self, cause: &SharedError) {
        let _first = self.failure.set(cause.clone());
        let last = self.writer.load();
        self.writer.publish(ProjectionProgress {
            status: ProjectionStatus::Failed,
            applied_events: last.applied_events,
            applied_batches: last.applied_batches,
        });
        self.catch_up_rx.close();
        while let Ok(reply) = self.catch_up_rx.try_recv() {
            let _gone = reply.send(Err(cause.clone()));
        }
        for waiter in self.waiters.drain(..) {
            let _gone = waiter.reply.send(Err(cause.clone()));
        }
    }

    pub(crate) async fn admit_waiter<Backend>(
        &mut self,
        store: &Store<Backend>,
        durable_pos: Option<&Pos>,
        progress: ProjectionProgress,
        reply: CatchUpReply,
    ) -> Result<(), ProjectionFailure>
    where
        Backend: AllWatermarkStore<AllPosition = Pos>,
    {
        if reply.is_closed() {
            return Ok(());
        }
        self.waiters.retain(|waiter| !waiter.reply.is_closed());
        let head = match store.await_readable_head().await {
            Ok(head) => head,
            Err(cause) => {
                let answer = classify(&cause);
                let cause = SharedError::new(cause);
                let _gone = reply.send(Err(cause.clone()));
                return match answer {
                    // Only this caller is affected: the log itself is still followed.
                    StoreAnswer::Repeat => Ok(()),
                    StoreAnswer::Fault => Err(ProjectionFailure::shared_store(cause)),
                };
            }
        };
        match head {
            None => {
                let _gone = reply.send(Ok(progress));
            }
            Some(target) => {
                if durable_pos.is_some_and(|observed| *observed >= target) {
                    let _gone = reply.send(Ok(progress));
                } else if self.waiters.len() >= MAX_CATCH_UP_WAITERS {
                    let _gone = reply.send(Err(SharedError::new(CatchUpWaitersFull {
                        limit: MAX_CATCH_UP_WAITERS,
                    })));
                } else {
                    self.waiters.push(PendingWaiter { target, reply });
                }
            }
        }
        Ok(())
    }

    pub(crate) fn satisfy_reached(
        &mut self,
        durable_pos: Option<&Pos>,
        progress: ProjectionProgress,
    ) {
        if self.waiters.is_empty() {
            return;
        }
        let Some(observed) = durable_pos else {
            self.waiters.retain(|waiter| !waiter.reply.is_closed());
            return;
        };
        let mut idx = 0;
        while idx < self.waiters.len() {
            if self.waiters[idx].reply.is_closed() {
                drop(self.waiters.swap_remove(idx));
            } else if *observed >= self.waiters[idx].target {
                let waiter = self.waiters.swap_remove(idx);
                let _gone = waiter.reply.send(Ok(progress));
            } else {
                idx += 1;
            }
        }
    }

    pub(crate) fn has_waiters(&self) -> bool {
        !self.waiters.is_empty()
    }
}
