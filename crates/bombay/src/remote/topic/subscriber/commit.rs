//! One compare-and-swap checkpoint commit and the revision it leaves known
//! (`TOPIC-05`).

use core::error::Error;
use core::time::Duration;

use tokio::time::timeout;

use crate::ports::topic::{
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointPort, TopicCheckpointRevisionState,
};

/// What one checkpoint commit ended as, and what it learned of the stored
/// revision.
pub(crate) struct CheckpointCommit<CheckpointError: Error + Send + Sync + 'static> {
    pub(crate) outcome: Result<TopicCheckpoint, TopicCheckpointError<CheckpointError>>,
    /// The revision state the next commit for this publisher starts from;
    /// `None` when this commit learned nothing.
    pub(crate) revision: Option<TopicCheckpointRevisionState>,
}

/// Commit `advance` against the revision `known` for its publisher, waiting at
/// most `within` for `store`.
///
/// A store still silent at the bound may have applied the commit, so the next
/// one must reload.
pub(crate) async fn commit_advance<C: TopicCheckpointPort>(
    store: &C,
    known: Option<TopicCheckpointRevisionState>,
    advance: TopicCheckpointAdvance,
    within: Duration,
) -> CheckpointCommit<C::Error> {
    match timeout(within, settle_advance(store, known, advance)).await {
        Ok(commit) => commit,
        Err(_elapsed) => CheckpointCommit {
            outcome: Err(TopicCheckpointError::TimedOut { within }),
            revision: Some(TopicCheckpointRevisionState::UncertainReloadRequired),
        },
    }
}

/// Settle `advance` for as long as `store` takes.
///
/// An unknown or uncertain revision is reloaded first: a stored checkpoint
/// already at `advance` is the answer, so a commit whose outcome was
/// uncertain is never applied twice. A conflict leaves the stored revision
/// known, and an uncertain outcome requires the next commit to reload.
async fn settle_advance<C: TopicCheckpointPort>(
    store: &C,
    known: Option<TopicCheckpointRevisionState>,
    advance: TopicCheckpointAdvance,
) -> CheckpointCommit<C::Error> {
    let mut revision = None;
    let expected = match known {
        Some(TopicCheckpointRevisionState::Initial) => TopicCheckpointExpectation::Initial,
        Some(TopicCheckpointRevisionState::Known(stored)) => {
            TopicCheckpointExpectation::Revision(stored)
        }
        None | Some(TopicCheckpointRevisionState::UncertainReloadRequired) => {
            match store.load(advance.key()).await {
                Err(error) => {
                    return CheckpointCommit {
                        outcome: Err(error),
                        revision,
                    };
                }
                Ok(Some(loaded)) if &loaded.key != advance.key() => {
                    return CheckpointCommit {
                        outcome: Err(TopicCheckpointError::Regression),
                        revision,
                    };
                }
                Ok(Some(loaded)) => {
                    revision = Some(TopicCheckpointRevisionState::Known(loaded.revision));
                    if loaded.epoch == advance.epoch()
                        && &loaded.publisher_runtime == advance.publisher_runtime()
                        && loaded.last_sequence == advance.last_sequence()
                    {
                        return CheckpointCommit {
                            outcome: Ok(loaded),
                            revision,
                        };
                    }
                    TopicCheckpointExpectation::Revision(loaded.revision)
                }
                Ok(None) => {
                    revision = Some(TopicCheckpointRevisionState::Initial);
                    TopicCheckpointExpectation::Initial
                }
            }
        }
    };
    match store.commit(expected, advance).await {
        Ok(committed) => CheckpointCommit {
            revision: Some(TopicCheckpointRevisionState::Known(committed.revision)),
            outcome: Ok(committed),
        },
        Err(TopicCheckpointError::Conflict { expected, stored }) => CheckpointCommit {
            revision: Some(stored.map_or(
                TopicCheckpointRevisionState::Initial,
                TopicCheckpointRevisionState::Known,
            )),
            outcome: Err(TopicCheckpointError::Conflict { expected, stored }),
        },
        Err(
            uncertain
            @ (TopicCheckpointError::Uncertain(_) | TopicCheckpointError::TimedOut { .. }),
        ) => CheckpointCommit {
            revision: Some(TopicCheckpointRevisionState::UncertainReloadRequired),
            outcome: Err(uncertain),
        },
        Err(other) => CheckpointCommit {
            outcome: Err(other),
            revision,
        },
    }
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;
    use core::future::{Future, pending, ready};
    use core::num::{NonZeroU64, NonZeroUsize};

    use super::super::super::tests::session;
    use super::*;
    use crate::ports::topic::{TopicCheckpointKey, TopicCheckpointScope};

    const WITHIN: Duration = Duration::from_millis(10);

    /// A store that never answers a commit, though it persists `applied`.
    struct SilentCommits {
        applied: TopicCheckpoint,
    }

    impl TopicCheckpointPort for SilentCommits {
        type Error = Infallible;

        fn load_topic<'a>(
            &'a self,
            _scope: TopicCheckpointScope<'a>,
            _limit: NonZeroUsize,
        ) -> impl Future<Output = Result<Vec<TopicCheckpoint>, TopicCheckpointError>> + Send + 'a
        {
            ready(Ok(vec![self.applied.clone()]))
        }

        fn load<'a>(
            &'a self,
            _key: &'a TopicCheckpointKey,
        ) -> impl Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError>> + Send + 'a
        {
            ready(Ok(Some(self.applied.clone())))
        }

        async fn commit(
            &self,
            _expected: TopicCheckpointExpectation,
            _advance: TopicCheckpointAdvance,
        ) -> Result<TopicCheckpoint, TopicCheckpointError> {
            pending().await
        }
    }

    fn advance() -> TopicCheckpointAdvance {
        let session = session();
        TopicCheckpointAdvance::new(
            TopicCheckpointKey {
                deployment: session.deployment,
                tenant: session.tenant,
                subscriber: session.publisher.actor.clone(),
                topic: session.topic,
                publisher: session.publisher.key(),
            },
            session.epoch,
            session.publisher.runtime,
            7,
        )
        .expect("sequence 7 is not exhausted")
    }

    #[tokio::test]
    async fn a_silent_commit_ends_uncertain_and_the_next_one_reloads_what_it_applied() {
        let applied = advance().into_checkpoint(NonZeroU64::MIN);
        let store = SilentCommits {
            applied: applied.clone(),
        };
        let silent = commit_advance(
            &store,
            Some(TopicCheckpointRevisionState::Initial),
            advance(),
            WITHIN,
        )
        .await;
        assert!(matches!(
            silent.outcome,
            Err(TopicCheckpointError::TimedOut { within }) if within == WITHIN
        ));
        assert_eq!(
            silent.revision,
            Some(TopicCheckpointRevisionState::UncertainReloadRequired)
        );

        let next = commit_advance(&store, silent.revision, advance(), WITHIN).await;
        assert_eq!(next.outcome.expect("the reload answers"), applied);
        assert_eq!(
            next.revision,
            Some(TopicCheckpointRevisionState::Known(NonZeroU64::MIN))
        );
    }
}
