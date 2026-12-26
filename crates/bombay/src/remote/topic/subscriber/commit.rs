//! One compare-and-swap checkpoint commit and the revision it leaves known
//! (`TOPIC-05`).

use core::error::Error;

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

/// Commit `advance` against the revision `known` for its publisher.
///
/// An unknown or uncertain revision is reloaded first: a stored checkpoint
/// already at `advance` is the answer, so a commit whose outcome was
/// uncertain is never applied twice. A conflict leaves the stored revision
/// known, and an uncertain outcome requires the next commit to reload.
pub(crate) async fn commit_advance<C: TopicCheckpointPort>(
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
        Err(TopicCheckpointError::Uncertain(cause)) => CheckpointCommit {
            revision: Some(TopicCheckpointRevisionState::UncertainReloadRequired),
            outcome: Err(TopicCheckpointError::Uncertain(cause)),
        },
        Err(other) => CheckpointCommit {
            outcome: Err(other),
            revision,
        },
    }
}
