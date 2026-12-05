use core::future::{Future, ready};
use core::num::NonZeroU64;
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore, InMemoryStoreError};
use futures_util::{Stream, TryStreamExt, stream};
use mnesis::Version;
use mnesis_store::inbox::{
    AuthorityChange, CommandCommit, CommandInbox, CommandKey, CommandLookup, CommandOutcome,
    CommandReceipt, CommandWrite, GuardedCommit, GuardedWrite, PolicyChange, PolicyInbox,
    PolicyRead, PolicyRevision, PolicyValue, RecordedCommand,
};
use mnesis_store::{
    AllPosition, AppendError, PendingBatch, PendingEnvelope, PersistedEnvelope, RawEventStore,
    Store, StreamKey,
};
use tokio::sync::{mpsc, oneshot};

use super::super::Gate;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error(transparent)]
    Native(#[from] InMemoryStoreError),
    #[error("store acknowledgement lost")]
    Lost(#[source] oneshot::error::RecvError),
    #[error("transfer acknowledgement lost")]
    LostTransfer,
    #[error("policy acknowledgement lost")]
    LostPolicy,
    #[error("cursor belongs to another test partition")]
    WrongPartition,
    #[error("expected a guarded write")]
    Unguarded,
    #[error("test transport failed with marker {0}")]
    Transport(Box<u64>),
}

pub(crate) enum ReadReply {
    Failed(Fault),
    Restored(Store<InMemoryStore>),
    #[cfg(feature = "remote")]
    Held(Arc<Gate>),
}

#[derive(Default)]
pub(crate) struct Reads(Mutex<Option<ReadReply>>);

impl Reads {
    pub(crate) fn next(&self, reply: ReadReply) {
        let previous = self.0.lock().expect("point read fixture").replace(reply);
        assert!(
            previous.is_none(),
            "each injected observation is consumed once"
        );
    }
}

pub(crate) type Commit = Result<GuardedCommit<Cursor>, AppendError<Fault>>;

pub(crate) const PARTITION: [u8; 8] = *b"wallet-A";

/// A checkpoint names the backing partition and the native position within it.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Cursor {
    pub(crate) partition: [u8; 8],
    pub(crate) position: InMemoryAllPos,
}

impl Cursor {
    pub(crate) const fn at(position: InMemoryAllPos) -> Self {
        Self {
            partition: PARTITION,
            position,
        }
    }
}

impl AllPosition for Cursor {}

pub(super) fn receipt(saved: CommandReceipt<InMemoryAllPos>) -> CommandReceipt<Cursor> {
    CommandReceipt {
        version: saved.version,
        position: saved.position.map(Cursor::at),
    }
}

fn record(saved: RecordedCommand<InMemoryAllPos>) -> RecordedCommand<Cursor> {
    RecordedCommand {
        receipt: receipt(saved.receipt),
        outcome: saved.outcome,
    }
}

fn lookup(saved: CommandLookup<InMemoryAllPos>) -> CommandLookup<Cursor> {
    match saved {
        CommandLookup::Recorded(saved) => CommandLookup::Recorded(record(saved)),
        CommandLookup::Missing => CommandLookup::Missing,
        CommandLookup::FingerprintMismatch => CommandLookup::FingerprintMismatch,
    }
}

fn point(saved: PolicyRead<InMemoryAllPos>) -> PolicyRead<Cursor> {
    PolicyRead {
        epoch: saved.epoch,
        head: saved.head,
        policy: saved.policy,
        command: saved.command.map(lookup),
    }
}

fn commit(saved: GuardedCommit<InMemoryAllPos>) -> GuardedCommit<Cursor> {
    match saved {
        GuardedCommit::Checked(checked) => GuardedCommit::Checked(match checked {
            CommandCommit::Committed(saved) => CommandCommit::Committed(receipt(saved)),
            CommandCommit::Replayed(saved) => CommandCommit::Replayed(record(saved)),
            CommandCommit::FingerprintMismatch => CommandCommit::FingerprintMismatch,
            CommandCommit::StaleAuthority { current } => CommandCommit::StaleAuthority { current },
        }),
        GuardedCommit::StalePolicy(saved) => GuardedCommit::StalePolicy(point(saved)),
        GuardedCommit::HeadRegressed { actual } => GuardedCommit::HeadRegressed { actual },
    }
}

#[derive(Default)]
pub(crate) struct Counts {
    pub(crate) reads: AtomicUsize,
    pub(crate) scans: AtomicUsize,
    pub(crate) transfers: AtomicUsize,
    pub(crate) submits: AtomicUsize,
}

pub(crate) struct Pending {
    pub(crate) write: StoredWrite,
    pub(crate) ack: oneshot::Sender<Commit>,
}

pub(crate) struct StoredWrite {
    pub(crate) stream: StreamKey,
    pub(crate) revision: Option<PolicyRevision>,
    pub(crate) key: CommandKey,
    pub(crate) epoch: NonZeroU64,
    pub(crate) expected: Option<Version>,
    pub(crate) events: Vec<PendingEnvelope>,
    pub(crate) record: Option<CommandOutcome>,
}

impl StoredWrite {
    pub(crate) async fn apply(&self, store: &InMemoryStore) -> Commit {
        let events = self
            .events
            .split_first()
            .map(|(first, rest)| PendingBatch::from_parts(first, rest));
        store
            .commit_guarded(
                &self.stream,
                self.revision,
                GuardedWrite {
                    key: self.key,
                    epoch: self.epoch,
                    expected: self.expected,
                    events,
                    record: self.record.clone(),
                },
            )
            .await
            .map(commit)
            .map_err(append_error)
    }
}

pub(crate) enum Acknowledgement {
    Acknowledge,
    Lost,
}

pub(crate) struct Observed {
    pub(crate) store: Store<InMemoryStore>,
    pub(crate) counts: Arc<Counts>,
    pub(crate) gate: Option<mpsc::Sender<Pending>>,
    pub(crate) scans: Option<Arc<Gate>>,
    pub(crate) before_submit: Option<Arc<Gate>>,
    pub(crate) transfer_reply: Acknowledgement,
    pub(crate) policy_reply: Acknowledgement,
    pub(crate) policy_gate: Option<Arc<Gate>>,
    pub(crate) reads: Arc<Reads>,
}

impl Observed {
    pub(crate) fn new(store: Store<InMemoryStore>) -> Self {
        Self {
            store,
            counts: Arc::default(),
            gate: None,
            scans: None,
            before_submit: None,
            transfer_reply: Acknowledgement::Acknowledge,
            policy_reply: Acknowledgement::Acknowledge,
            policy_gate: None,
            reads: Arc::default(),
        }
    }
}

fn append_error(error: AppendError<InMemoryStoreError>) -> AppendError<Fault> {
    match error {
        AppendError::Conflict {
            stream_id,
            expected,
            actual,
        } => AppendError::Conflict {
            stream_id,
            expected,
            actual,
        },
        AppendError::Store(cause) => AppendError::Store(Fault::Native(cause)),
        _ => panic!("unexpected append error in the pinned inbox"),
    }
}

impl RawEventStore for Observed {
    type Error = Fault;
    type Stream =
        stream::MapErr<<InMemoryStore as RawEventStore>::Stream, fn(InMemoryStoreError) -> Fault>;
    type AllStream =
        Pin<Box<dyn Stream<Item = Result<(Cursor, StreamKey, PersistedEnvelope), Fault>> + Send>>;
    type AllPosition = Cursor;

    async fn read_stream(&self, stream: &StreamKey, from: Version) -> Result<Self::Stream, Fault> {
        self.counts.scans.fetch_add(1, Ordering::Relaxed);
        if let Some(gate) = &self.scans {
            gate.wait().await;
        }
        Ok(self
            .store
            .raw()
            .read_stream(stream, from)
            .await?
            .map_err(Fault::Native as fn(_) -> _))
    }

    async fn read_all(&self, from: Option<Cursor>) -> Result<Self::AllStream, Fault> {
        if from.is_some_and(|cursor| cursor.partition != PARTITION) {
            return Err(Fault::WrongPartition);
        }
        let events = self
            .store
            .raw()
            .read_all(from.map(|cursor| cursor.position))
            .await?;
        Ok(Box::pin(
            events
                .map_ok(|(position, key, event)| (Cursor::at(position), key, event))
                .map_err(Fault::Native),
        ))
    }

    async fn append(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        batch: PendingBatch<'_>,
    ) -> Result<Cursor, AppendError<Fault>> {
        self.store
            .raw()
            .append(stream, expected, batch)
            .await
            .map(Cursor::at)
            .map_err(append_error)
    }
}

impl CommandInbox for Observed {
    async fn transfer_authority(
        &self,
        stream: &StreamKey,
        expected: Option<NonZeroU64>,
    ) -> Result<AuthorityChange, Fault> {
        self.counts.transfers.fetch_add(1, Ordering::Relaxed);
        let reply = self
            .store
            .raw()
            .transfer_authority(stream, expected)
            .await?;
        match (&self.transfer_reply, reply) {
            (Acknowledgement::Lost, AuthorityChange::Advanced(_)) => Err(Fault::LostTransfer),
            (_, reply) => Ok(reply),
        }
    }

    async fn lookup_command(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<CommandLookup<Cursor>, Fault> {
        self.store
            .raw()
            .lookup_command(stream, key)
            .await
            .map(lookup)
            .map_err(Fault::Native)
    }

    fn commit_command(
        &self,
        _: &StreamKey,
        _: CommandWrite<'_>,
    ) -> impl Future<Output = Result<CommandCommit<Cursor>, AppendError<Fault>>> + Send {
        ready(Err(AppendError::Store(Fault::Unguarded)))
    }
}

impl PolicyInbox for Observed {
    async fn read_policy(
        &self,
        stream: &StreamKey,
        key: Option<CommandKey>,
    ) -> Result<PolicyRead<Cursor>, Fault> {
        let mut store = &self.store;
        let restored;
        if key.is_some() {
            self.counts.reads.fetch_add(1, Ordering::Relaxed);
            let next = self.reads.0.lock().expect("point read fixture").take();
            match next {
                Some(ReadReply::Failed(cause)) => return Err(cause),
                Some(ReadReply::Restored(previous)) => {
                    restored = previous;
                    store = &restored;
                }
                #[cfg(feature = "remote")]
                Some(ReadReply::Held(gate)) => gate.wait().await,
                None => {}
            }
        }
        store
            .raw()
            .read_policy(stream, key)
            .await
            .map(point)
            .map_err(Fault::Native)
    }

    async fn compare_policy(
        &self,
        stream: &StreamKey,
        expected: Option<PolicyRevision>,
        value: PolicyValue,
    ) -> Result<PolicyChange, Fault> {
        if let Some(gate) = &self.policy_gate {
            gate.wait().await;
        }
        let reply = self
            .store
            .raw()
            .compare_policy(stream, expected, value)
            .await?;
        match (&self.policy_reply, reply) {
            (Acknowledgement::Lost, PolicyChange::Applied(_)) => Err(Fault::LostPolicy),
            (_, reply) => Ok(reply),
        }
    }

    async fn commit_guarded(
        &self,
        stream: &StreamKey,
        revision: Option<PolicyRevision>,
        write: GuardedWrite<'_>,
    ) -> Commit {
        self.counts.submits.fetch_add(1, Ordering::Relaxed);
        if let Some(before_submit) = &self.before_submit {
            before_submit.wait().await;
        }
        let Some(gate) = &self.gate else {
            return self
                .store
                .raw()
                .commit_guarded(stream, revision, write)
                .await
                .map(commit)
                .map_err(append_error);
        };
        let (ack, answer) = oneshot::channel();
        let pending = Pending {
            write: StoredWrite {
                stream: stream.clone(),
                revision,
                key: write.key,
                epoch: write.epoch,
                expected: write.expected,
                events: write
                    .events
                    .map_or_else(Vec::new, |events| events.iter().cloned().collect()),
                record: write.record,
            },
            ack,
        };
        gate.try_send(pending)
            .expect("the controller admits exactly one pending operation");
        answer
            .await
            .map_err(|cause| AppendError::Store(Fault::Lost(cause)))?
    }
}
