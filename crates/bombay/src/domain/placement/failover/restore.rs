use crate::domain::auth::{DeploymentId, IssuerAuthority, NodeAid, PrincipalAid};
use crate::domain::durable::{StreamHead, StreamScope, StreamVersion};

use super::super::{OwnershipEpoch, PlacementScope};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RestoreScope<'scope> {
    pub placement: &'scope PlacementScope,
    pub node: &'scope NodeAid,
}

pub(crate) enum RestoreStream<'scope> {
    Volatile,
    Durable {
        key: StreamScope<'scope>,
        head: StreamHead,
    },
}

/// Identity of the authenticated immutable manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SnapshotId<'scope>(pub &'scope str);

pub(crate) struct RestoreSnapshot<'scope> {
    pub id: SnapshotId<'scope>,
    pub scope: RestoreScope<'scope>,
    pub last_issued: Option<OwnershipEpoch>,
    pub stream: RestoreStream<'scope>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct CredentialScope<'scope> {
    pub deployment: &'scope DeploymentId,
    pub node: &'scope NodeAid,
    pub issuer: &'scope PrincipalAid,
}

pub(crate) struct RestoreCredential<'scope> {
    pub scope: CredentialScope<'scope>,
    pub revision: u64,
}

pub(crate) struct RestoreRequest<'scope> {
    pub snapshot: RestoreSnapshot<'scope>,
    pub credential: RestoreCredential<'scope>,
}

pub(crate) enum ExternalHistory<'scope> {
    Reconciled { snapshot: SnapshotId<'scope> },
    Unresolved,
    AcknowledgedLoss { snapshot: SnapshotId<'scope> },
}

pub(crate) struct CredentialHead<'scope> {
    pub scope: CredentialScope<'scope>,
    pub authority: IssuerAuthority,
}

pub(crate) struct RestoreHead<'scope> {
    pub scope: RestoreScope<'scope>,
    pub last_issued: Option<OwnershipEpoch>,
    pub stream: RestoreStream<'scope>,
    pub credential: CredentialHead<'scope>,
    pub history: ExternalHistory<'scope>,
}

/// Current marks come from retained authority independent of the backup.
pub(crate) enum SnapshotRestoreFence<'scope> {
    Unavailable,
    Current(RestoreHead<'scope>),
}

#[must_use]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum RestoreRefusal {
    Unavailable,
    WrongScope,
    PlacementEpoch {
        restored: Option<OwnershipEpoch>,
        current: Option<OwnershipEpoch>,
    },
    WrongStreamKind,
    WrongStreamKey,
    StreamEpoch {
        restored: Option<OwnershipEpoch>,
        current: Option<OwnershipEpoch>,
    },
    StreamVersion {
        restored: StreamVersion,
        current: StreamVersion,
    },
    WrongCredentialScope,
    CredentialRevoked,
    CredentialRevision {
        offered: u64,
        current: u64,
    },
    WrongHistorySnapshot,
    AcknowledgedLoss,
    UnresolvedHistory,
}

impl SnapshotRestoreFence<'_> {
    /// Validate readiness inputs. Startup still needs fresh authority.
    pub(crate) fn check(&self, request: &RestoreRequest<'_>) -> Result<(), RestoreRefusal> {
        let Self::Current(head) = self else {
            return Err(RestoreRefusal::Unavailable);
        };
        let snapshot = &request.snapshot;
        if snapshot.scope != head.scope {
            return Err(RestoreRefusal::WrongScope);
        }
        if snapshot.last_issued != head.last_issued {
            return Err(RestoreRefusal::PlacementEpoch {
                restored: snapshot.last_issued,
                current: head.last_issued,
            });
        }
        snapshot.stream.check(&head.stream)?;
        let credential = &request.credential;
        if credential.scope != head.credential.scope
            || credential.scope.deployment != &head.scope.placement.deployment
            || credential.scope.node != head.scope.node
        {
            return Err(RestoreRefusal::WrongCredentialScope);
        }
        let IssuerAuthority::Active { revision } = head.credential.authority else {
            return Err(RestoreRefusal::CredentialRevoked);
        };
        if credential.revision != revision {
            return Err(RestoreRefusal::CredentialRevision {
                offered: credential.revision,
                current: revision,
            });
        }
        match head.history {
            ExternalHistory::Reconciled { snapshot: bound }
            | ExternalHistory::AcknowledgedLoss { snapshot: bound }
                if bound != snapshot.id =>
            {
                Err(RestoreRefusal::WrongHistorySnapshot)
            }
            ExternalHistory::Reconciled { .. } => Ok(()),
            ExternalHistory::AcknowledgedLoss { .. } => Err(RestoreRefusal::AcknowledgedLoss),
            ExternalHistory::Unresolved => Err(RestoreRefusal::UnresolvedHistory),
        }
    }
}

impl RestoreStream<'_> {
    fn check(&self, current: &Self) -> Result<(), RestoreRefusal> {
        match (self, current) {
            (Self::Volatile, Self::Volatile) => Ok(()),
            (
                Self::Durable {
                    key: restored_key,
                    head: restored,
                },
                Self::Durable {
                    key: current_key,
                    head: current,
                },
            ) => {
                if restored_key != current_key {
                    return Err(RestoreRefusal::WrongStreamKey);
                }
                if restored.epoch() != current.epoch() {
                    return Err(RestoreRefusal::StreamEpoch {
                        restored: restored.epoch(),
                        current: current.epoch(),
                    });
                }
                if restored.version() != current.version() {
                    return Err(RestoreRefusal::StreamVersion {
                        restored: restored.version(),
                        current: current.version(),
                    });
                }
                Ok(())
            }
            _ => Err(RestoreRefusal::WrongStreamKind),
        }
    }
}
