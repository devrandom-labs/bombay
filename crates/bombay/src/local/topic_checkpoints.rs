//! Bounded in-memory [`TopicCheckpointPort`] runtime implementation (`ADR 0001` Layer 2b).

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use std::collections::BTreeMap;

use parking_lot::Mutex;

use crate::ports::topic::{
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope, check_checkpoint_advance,
};

/// Bounded configuration for [`InMemoryTopicCheckpoints`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InMemoryTopicCheckpointsConfig {
    max_entries: NonZeroUsize,
}

impl InMemoryTopicCheckpointsConfig {
    /// Default bounded entry limit (1,024 checkpoints).
    pub const DEFAULT_MAX_ENTRIES: NonZeroUsize =
        const { NonZeroUsize::new(1_024).expect("default checkpoint entry cap is non-zero") };

    /// Standard bounded configuration (1,024 checkpoint entries).
    pub const fn standard() -> Self {
        Self {
            max_entries: Self::DEFAULT_MAX_ENTRIES,
        }
    }

    /// Override the maximum number of distinct checkpoint keys retained.
    pub const fn with_max_entries(mut self, max_entries: NonZeroUsize) -> Self {
        self.max_entries = max_entries;
        self
    }

    /// Read the maximum number of distinct checkpoint keys retained.
    #[must_use]
    pub const fn max_entries(self) -> NonZeroUsize {
        self.max_entries
    }
}

impl Default for InMemoryTopicCheckpointsConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// Bounded in-memory [`TopicCheckpointPort`] for deterministic tests, SIM
/// scenarios, and ephemeral local runs (`TOPIC-05`).
#[derive(Debug)]
pub struct InMemoryTopicCheckpoints {
    config: InMemoryTopicCheckpointsConfig,
    pub(crate) entries: Mutex<BTreeMap<TopicCheckpointKey, TopicCheckpoint>>,
}

impl InMemoryTopicCheckpoints {
    /// Construct an empty bounded in-memory checkpoint store.
    #[must_use]
    pub fn new(config: InMemoryTopicCheckpointsConfig) -> Self {
        Self {
            config,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Construct an empty in-memory checkpoint store with
    /// [`InMemoryTopicCheckpointsConfig::standard`].
    #[must_use]
    pub fn standard() -> Self {
        Self::new(InMemoryTopicCheckpointsConfig::standard())
    }

    /// Number of stored checkpoint entries.
    #[must_use]
    pub fn len(&self) -> usize {
        let entries = self.entries.lock();
        entries.len()
    }

    /// Return whether no checkpoints are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        let entries = self.entries.lock();
        entries.is_empty()
    }
}

impl Default for InMemoryTopicCheckpoints {
    fn default() -> Self {
        Self::standard()
    }
}

impl TopicCheckpointPort for InMemoryTopicCheckpoints {
    type Error = Infallible;

    fn load_topic<'a>(
        &'a self,
        scope: TopicCheckpointScope<'a>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self::Error>>> + Send + 'a
    {
        let loaded = {
            let entries = self.entries.lock();
            entries
                .iter()
                .filter(|(key, _)| scope.matches(key))
                .take(limit.get())
                .map(|(_, checkpoint)| checkpoint.clone())
                .collect()
        };
        ready(Ok(loaded))
    }

    fn load<'a>(
        &'a self,
        key: &'a TopicCheckpointKey,
    ) -> impl Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError<Self::Error>>>
    + Send
    + 'a {
        let loaded = {
            let entries = self.entries.lock();
            entries.get(key).cloned()
        };
        ready(Ok(loaded))
    }

    fn commit(
        &self,
        expected: TopicCheckpointExpectation,
        advance: TopicCheckpointAdvance,
    ) -> impl Future<Output = Result<TopicCheckpoint, TopicCheckpointError<Self::Error>>> + Send + '_
    {
        let result = {
            let mut entries = self.entries.lock();
            commit_in_memory(&mut entries, self.config.max_entries, expected, advance)
        };
        ready(result)
    }
}

fn commit_in_memory(
    entries: &mut BTreeMap<TopicCheckpointKey, TopicCheckpoint>,
    max_entries: NonZeroUsize,
    expected: TopicCheckpointExpectation,
    advance: TopicCheckpointAdvance,
) -> Result<TopicCheckpoint, TopicCheckpointError<Infallible>> {
    let next_revision = match (expected, entries.get(advance.key())) {
        (TopicCheckpointExpectation::Initial, None) => {
            if entries.len() >= max_entries.get() {
                return Err(TopicCheckpointError::CapacityExhausted);
            }
            NonZeroU64::MIN
        }
        (TopicCheckpointExpectation::Initial, Some(stored)) => {
            return Err(TopicCheckpointError::Conflict {
                expected,
                stored: Some(stored.revision),
            });
        }
        (TopicCheckpointExpectation::Revision(_), None) => {
            return Err(TopicCheckpointError::Conflict {
                expected,
                stored: None,
            });
        }
        (TopicCheckpointExpectation::Revision(expected_revision), Some(stored)) => {
            if stored.revision != expected_revision {
                return Err(TopicCheckpointError::Conflict {
                    expected,
                    stored: Some(stored.revision),
                });
            }
            check_checkpoint_advance::<Infallible>(stored, &advance)?;
            expected_revision
                .checked_add(1)
                .ok_or(TopicCheckpointError::RevisionExhausted)?
        }
    };
    let checkpoint = advance.into_checkpoint(next_revision);
    entries.insert(checkpoint.key.clone(), checkpoint.clone());
    Ok(checkpoint)
}

#[cfg(test)]
#[path = "../../tests/local_whitebox/topic_checkpoints.rs"]
mod tests;
