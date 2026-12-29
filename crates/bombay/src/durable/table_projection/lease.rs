//! The lease that elects the one replica which applies a clustered table projection.

use core::num::NonZeroU64;
use core::time::Duration;

use mnesis_store::bytes::Bytes;
use mnesis_store::table::{
    CommittedBatch, ExpectedEntry, ScopedTableBatch, StateTableStore, TableBatch,
    TableBatchBuildError, TableBatchBuilder, TableEntry, TableKeyError, TableRejection,
};
use mnesis_store::{Store, StreamKey};
use tokio::time::Instant;

use crate::domain::placement::{LeaseTerm, LeaseTermError};
use crate::durable::follow::Setback;
use crate::durable::projection::CheckpointId;
use crate::durable::projection::worker::ProjectionFailure;
use crate::durable::sharding::{HeldTerm, LeaseKeys, claim_lease, release_lease, renew_lease};
use crate::durable::state_table::CommitTablesError;

/// Why a projection cannot be elected by lease.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ProjectionLeaseError {
    #[error(transparent)]
    Term(#[from] LeaseTermError),
    #[error("the projection's lease has no valid key")]
    Key(#[from] TableKeyError),
    #[error("no identity could be drawn for this replica")]
    Identity(#[source] getrandom::Error),
}

/// One replica's part in the election for one checkpoint.
#[derive(Debug)]
pub(crate) struct ProjectionLease {
    table: StreamKey,
    keys: LeaseKeys,
    holder: Bytes,
    term: LeaseTerm,
    held: Option<HeldProjection>,
}

#[derive(Clone, Copy, Debug)]
struct HeldProjection {
    fence: NonZeroU64,
    renew_at: Instant,
}

/// Which replica applies the projection now.
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProjectionLeader {
    ThisReplica,
    Another,
}

enum LeaseCommit {
    Applied(CommittedBatch),
    Refused,
}

impl ProjectionLease {
    /// `table` is the store's table of projection leases.
    pub(crate) fn new(
        table: StreamKey,
        checkpoint: &CheckpointId,
        ttl: Duration,
    ) -> Result<Self, ProjectionLeaseError> {
        let mut holder = [0; 16];
        getrandom::fill(&mut holder).map_err(ProjectionLeaseError::Identity)?;
        // A checkpoint key may be longer than a table key.
        let lease = blake3::hash(checkpoint.as_ref());
        Ok(Self {
            table,
            keys: LeaseKeys::new(lease.as_bytes())?,
            holder: Bytes::copy_from_slice(&holder),
            // Nothing is served on the strength of the clock alone, so no part of the lease
            // is set aside for drift.
            term: LeaseTerm::new(ttl, Duration::ZERO)?,
            held: None,
        })
    }

    /// How long a replica waits between two looks at the lease.
    pub(crate) fn retry_every(&self) -> Duration {
        self.term.renew_every()
    }

    /// When the lease has to be renewed, while this replica holds it.
    pub(crate) fn renew_at(&self) -> Option<Instant> {
        self.held.map(|held| held.renew_at)
    }

    pub(crate) const fn leader(&self) -> ProjectionLeader {
        if self.held.is_some() {
            ProjectionLeader::ThisReplica
        } else {
            ProjectionLeader::Another
        }
    }

    pub(crate) fn guards(&self, table: &StreamKey) -> bool {
        self.table == *table
    }

    /// Another replica claimed the lease.
    pub(crate) const fn lost(&mut self) {
        self.held = None;
    }

    /// Claim the lease, or renew it.
    pub(crate) async fn campaign<Backend: StateTableStore>(
        &mut self,
        store: &Store<Backend>,
    ) -> Result<ProjectionLeader, Setback> {
        let mut batch = TableBatch::builder();
        match self.held {
            Some(held) => renew_lease(
                &mut batch,
                &self.keys,
                &HeldTerm {
                    holder: &self.holder,
                    fence: held.fence,
                    term: self.term,
                },
            ),
            None => claim_lease(&mut batch, &self.keys, &self.holder, self.term),
        }
        let sent = Instant::now();
        self.held = match (self.commit(store, batch).await?, self.held) {
            (LeaseCommit::Applied(committed), held) => held
                .map(|held| held.fence)
                .or(committed.last_revision)
                .map(|fence| HeldProjection {
                    fence,
                    // Past the clock's range the lease is due at once.
                    renew_at: sent.checked_add(self.term.renew_every()).unwrap_or(sent),
                }),
            (LeaseCommit::Refused, Some(_lost)) => None,
            // When the term was claimed is not known, so it is due at once.
            (LeaseCommit::Refused, None) => {
                self.unconfirmed_fence(store)
                    .await?
                    .map(|fence| HeldProjection {
                        fence,
                        renew_at: sent,
                    })
            }
        };
        Ok(self.leader())
    }

    /// The fence of the current tenure when it is this replica's own: the store applied its
    /// claim and the answer was lost.
    async fn unconfirmed_fence<Backend: StateTableStore>(
        &self,
        store: &Store<Backend>,
    ) -> Result<Option<NonZeroU64>, Setback> {
        let own = |row: &TableEntry| row.value == self.holder;
        let read = |key| async move {
            store
                .get_entry(&self.table, key)
                .await
                .map_err(ProjectionFailure::store)
        };
        if !read(self.keys.term()).await?.as_ref().is_some_and(own) {
            return Ok(None);
        }
        // A claim made since then has put its own holder into the fence row.
        let fence = read(self.keys.fence()).await?.filter(own);
        Ok(fence.map(|row| row.revision))
    }

    /// Give the lease up, so another replica need not wait until it expires.
    pub(crate) async fn resign<Backend: StateTableStore>(
        &mut self,
        store: &Store<Backend>,
    ) -> Result<(), Setback> {
        let Some(held) = self.held.take() else {
            return Ok(());
        };
        let mut batch = TableBatch::builder();
        release_lease(&mut batch, &self.keys, held.fence);
        self.commit(store, batch).await.map(drop)
    }

    /// What makes a checkpoint fail once another replica claimed the lease.
    pub(crate) fn precondition(&self) -> Result<Option<LeasePrecondition>, TableBatchBuildError> {
        let Some(held) = self.held else {
            return Ok(None);
        };
        let mut batch = TableBatch::builder();
        batch.expect(
            self.keys.fence().clone(),
            ExpectedEntry::Revision(held.fence),
        );
        Ok(Some(LeasePrecondition {
            table: self.table.clone(),
            batch: batch.build()?,
        }))
    }

    async fn commit<Backend: StateTableStore>(
        &self,
        store: &Store<Backend>,
        batch: TableBatchBuilder,
    ) -> Result<LeaseCommit, Setback> {
        let batch = batch.build().map_err(ProjectionFailure::read_side)?;
        let scoped = ScopedTableBatch {
            table: &self.table,
            batch: &batch,
        };
        match store
            .commit_table_batches(&[scoped])
            .await
            .map_err(CommitTablesError::from_store)
        {
            Ok(committed) => committed
                .into_iter()
                .next()
                .map(LeaseCommit::Applied)
                .ok_or(Setback::Refused),
            Err(CommitTablesError::Rejected {
                rejection: TableRejection::Conflict { .. },
                ..
            }) => Ok(LeaseCommit::Refused),
            // Every write here may be repeated, also after it was applied.
            Err(CommitTablesError::NotApplied(_) | CommitTablesError::Uncertain(_)) => {
                Err(Setback::Refused)
            }
            Err(lasting) => Err(ProjectionFailure::read_side(lasting).into()),
        }
    }
}

/// One more table of a checkpoint's commit.
pub(crate) struct LeasePrecondition {
    pub(crate) table: StreamKey,
    pub(crate) batch: TableBatch,
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis_store::{Store, StreamKey};
    use tokio::time::Instant;

    use super::{ProjectionLeader, ProjectionLease};
    use crate::durable::projection::CheckpointId;
    use crate::ports::placement::ProtocolName;

    fn replica() -> ProjectionLease {
        let name = ProtocolName::try_from(Box::<str>::from("totals")).expect("a protocol name");
        ProjectionLease::new(
            StreamKey::from_slice(b"leases"),
            &CheckpointId::new(&name, b"totals".to_vec()),
            Duration::from_secs(10),
        )
        .expect("a valid lease")
    }

    #[tokio::test]
    async fn a_replica_whose_claim_was_applied_without_an_answer_leads() {
        let store = Store::new(InMemoryStore::new());
        let (mut unanswered, mut standby) = (replica(), replica());
        assert_eq!(
            unanswered
                .campaign(&store)
                .await
                .expect("the store answers"),
            ProjectionLeader::ThisReplica
        );
        // The store applied the claim, and this replica never heard of it.
        unanswered.held = None;

        assert_eq!(
            standby.campaign(&store).await.expect("the store answers"),
            ProjectionLeader::Another
        );
        assert_eq!(
            unanswered
                .campaign(&store)
                .await
                .expect("the store answers"),
            ProjectionLeader::ThisReplica
        );
        assert!(
            unanswered
                .renew_at()
                .is_some_and(|due| due <= Instant::now()),
            "a term of unknown age is renewed at once"
        );
    }
}
