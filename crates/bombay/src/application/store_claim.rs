//! What a durable registration holds exclusively in an application's store.

use mnesis_store::StreamKey;

use super::job_queue::JobQueueRefusal;
use super::projection::ProjectionRefusal;
use super::registration::StartupRefusal;
use super::state_table::StateTableRefusal;
use crate::durable::job::JobQueueKeys;
use crate::durable::mnesis_port::StreamScope;
use crate::durable::projection::CheckpointId;
use crate::ports::identity::ProtocolName;

/// One durable table claimed exclusively by a state table or table projector.
pub(crate) struct ClaimedTable {
    pub(crate) owner: &'static str,
    pub(crate) key: StreamKey,
}

/// What one durable registration holds exclusively in the application's store.
pub(crate) enum StoreClaim {
    /// The stream key space a hosted aggregate writes.
    Streams {
        aggregate: &'static str,
        scope: StreamScope,
    },
    /// The checkpoint a hosted projection or sink replaces.
    Checkpoint {
        projection: &'static str,
        name: ProtocolName,
        checkpoint: CheckpointId,
    },
    /// An operational state table written directly through `StateTable<T>`.
    StateTable {
        schema: &'static str,
        key: StreamKey,
    },
    /// The table and the intake checkpoint of a job queue.
    JobQueue {
        queue: &'static str,
        keys: JobQueueKeys,
    },
    /// One checkpoint plus every state table owned exclusively by a `TableProjector`.
    TableProjection {
        projection: &'static str,
        name: ProtocolName,
        checkpoint: CheckpointId,
        tables: Vec<ClaimedTable>,
    },
}

impl StoreClaim {
    fn checkpoint_entry(&self) -> Option<(&'static str, &ProtocolName, &CheckpointId)> {
        match self {
            Self::Checkpoint {
                projection,
                name,
                checkpoint,
            }
            | Self::TableProjection {
                projection,
                name,
                checkpoint,
                ..
            } => Some((projection, name, checkpoint)),
            // An intake's checkpoint key has a prefix of its own, so only the same
            // queue can hold it.
            Self::Streams { .. } | Self::StateTable { .. } | Self::JobQueue { .. } => None,
        }
    }

    fn visit_tables(
        &self,
        mut visit: impl FnMut(&'static str, &StreamKey) -> Result<(), StartupRefusal>,
    ) -> Result<(), StartupRefusal> {
        match self {
            Self::StateTable { schema, key } => visit(schema, key),
            Self::JobQueue { queue, keys } => visit(queue, &keys.table),
            Self::TableProjection { tables, .. } => {
                for claimed in tables {
                    visit(claimed.owner, &claimed.key)?;
                }
                Ok(())
            }
            Self::Streams { .. } | Self::Checkpoint { .. } => Ok(()),
        }
    }

    pub(super) fn validate_internal(&self) -> Result<(), StartupRefusal> {
        if let Self::TableProjection { tables, .. } = self {
            for (idx, first) in tables.iter().enumerate() {
                for second in &tables[idx + 1..] {
                    if first.key == second.key {
                        return Err(StartupRefusal::StateTable(
                            StateTableRefusal::DuplicateTable {
                                first: first.owner,
                                second: second.owner,
                            },
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Refuse `later` when it claims what this earlier registration holds.
    pub(crate) fn admit(&self, later: &Self) -> Result<(), StartupRefusal> {
        if let (
            Self::Streams {
                aggregate: first,
                scope: held,
            },
            Self::Streams {
                aggregate: second,
                scope,
            },
        ) = (self, later)
            && held == scope
        {
            return Err(StartupRefusal::SharedStreamSpace { first, second });
        }
        if let (Some((_first_proj, _first_name, held)), Some((projection, name, checkpoint))) =
            (self.checkpoint_entry(), later.checkpoint_entry())
            && held == checkpoint
        {
            return Err(StartupRefusal::Projection(
                ProjectionRefusal::DuplicateCheckpoint {
                    projection,
                    name: name.clone(),
                },
            ));
        }
        if let (Self::JobQueue { queue: first, keys }, Self::JobQueue { queue, keys: next }) =
            (self, later)
            && keys.name == next.name
        {
            return Err(StartupRefusal::JobQueue {
                queue,
                refusal: JobQueueRefusal::DuplicateQueue {
                    name: next.name.clone(),
                    first,
                },
            });
        }
        self.visit_tables(|first_owner, held_key| {
            later.visit_tables(|second_owner, next_key| {
                if held_key == next_key {
                    return Err(self.shared_table(later, first_owner, second_owner));
                }
                Ok(())
            })
        })
    }

    /// The refusal of `later`, one of whose tables this registration holds.
    const fn shared_table(
        &self,
        later: &Self,
        first: &'static str,
        second: &'static str,
    ) -> StartupRefusal {
        let (queue, owner) = match (self, later) {
            (_, Self::JobQueue { queue, .. }) => (*queue, first),
            (Self::JobQueue { queue, .. }, _) => (*queue, second),
            _ => {
                return StartupRefusal::StateTable(StateTableRefusal::DuplicateTable {
                    first,
                    second,
                });
            }
        };
        StartupRefusal::JobQueue {
            queue,
            refusal: JobQueueRefusal::TableClaimed { owner },
        }
    }
}
