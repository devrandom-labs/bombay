//! Stale restore readiness gate (`FAIL-09`, `C-09`): owned mirrors of the Layer 2a
//! [`SnapshotRestoreFence`] inputs, the retained-authority port, and the
//! [`RestoreReadiness`] token that [`super::ActiveGrantTable::seed_restored`] consumes.

use core::error::Error;
use core::future::Future;

use crate::domain::auth::{DeploymentId, IssuerAuthority, NodeAid, PrincipalAid};
use crate::domain::durable::StreamHead;
use crate::domain::placement::{
    CredentialHead, CredentialScope, ExternalHistory, OwnershipEpoch, PlacementScope,
    RestoreCredential, RestoreHead, RestoreRefusal, RestoreRequest, RestoreScope, RestoreSnapshot,
    RestoreStream, SnapshotId, SnapshotRestoreFence,
};
use crate::ports::outbox::OwnedStreamScope;

/// Identity of one authenticated immutable backup manifest (1 to [`Self::MAX_BYTES`] bytes).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManifestId(String);

/// Why a [`ManifestId`] was refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ManifestIdError {
    #[error("manifest id is empty")]
    Empty,
    #[error("manifest id is {len} bytes, max {max}")]
    TooLong { len: usize, max: usize },
}

impl ManifestId {
    /// Largest accepted manifest id, in bytes.
    pub const MAX_BYTES: usize = 256;

    /// Validate a manifest id.
    ///
    /// # Errors
    /// [`ManifestIdError::Empty`] or [`ManifestIdError::TooLong`].
    pub fn new(id: impl Into<String>) -> Result<Self, ManifestIdError> {
        let id = id.into();
        match id.len() {
            0 => Err(ManifestIdError::Empty),
            len if len > Self::MAX_BYTES => Err(ManifestIdError::TooLong {
                len,
                max: Self::MAX_BYTES,
            }),
            _ => Ok(Self(id)),
        }
    }

    /// Borrow the manifest id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Stream marks of one restore, used for both the snapshot and the retained head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnedRestoreStream {
    Volatile,
    Durable {
        key: OwnedStreamScope,
        head: StreamHead,
    },
}

/// The deployment, node and issuer one restore credential is bound to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedCredentialScope {
    pub deployment: DeploymentId,
    pub node: NodeAid,
    pub issuer: PrincipalAid,
}

/// The credential captured in a backup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedRestoreCredential {
    pub scope: OwnedCredentialScope,
    pub revision: u64,
}

/// The issuer's current authority over the credential scope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedCredentialHead {
    pub scope: OwnedCredentialScope,
    pub authority: IssuerAuthority,
}

/// What retained authority knows about external effects since a manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OwnedExternalHistory {
    Reconciled { manifest: ManifestId },
    Unresolved,
    AcknowledgedLoss { manifest: ManifestId },
}

/// The marks one backup carries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedRestoreSnapshot {
    pub manifest: ManifestId,
    pub scope: PlacementScope,
    pub node: NodeAid,
    pub last_issued: Option<OwnershipEpoch>,
    pub stream: OwnedRestoreStream,
    pub credential: OwnedRestoreCredential,
}

/// The current marks held by retained authority, independent of the backup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OwnedRestoreHead {
    pub scope: PlacementScope,
    pub node: NodeAid,
    pub last_issued: Option<OwnershipEpoch>,
    pub stream: OwnedRestoreStream,
    pub credential: OwnedCredentialHead,
    pub history: OwnedExternalHistory,
}

/// Mirrors `SnapshotRestoreFence`: retained authority independent of the backup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedRestore {
    Unavailable,
    Current(Box<OwnedRestoreHead>),
}

/// Authority retained outside the backup that reports the current restore marks.
///
/// `snapshot` only names what to read. An implementation must read every mark of
/// [`OwnedRestoreHead`] from state the backup did not restore, and never copy one from
/// `snapshot`: a copied mark always matches, which makes [`verify_restore`] vacuous.
pub trait RetainedRestoreAuthority: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    /// Read the current marks for `snapshot`'s scope.
    fn retained<'a>(
        &'a self,
        snapshot: &'a OwnedRestoreSnapshot,
    ) -> impl Future<Output = Result<RetainedRestore, Self::Error>> + Send + 'a;
}

/// Proof that restore inputs are consistent for one scope and node. It grants no placement, session or write authority.
#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestoreReadiness {
    manifest: ManifestId,
    scope: PlacementScope,
    node: NodeAid,
    last_issued: Option<OwnershipEpoch>,
}

impl RestoreReadiness {
    /// The verified manifest.
    #[must_use]
    pub const fn manifest(&self) -> &ManifestId {
        &self.manifest
    }

    /// The restored placement scope.
    #[must_use]
    pub const fn scope(&self) -> &PlacementScope {
        &self.scope
    }

    /// The node the restore is bound to.
    #[must_use]
    pub const fn node(&self) -> &NodeAid {
        &self.node
    }

    /// The last ownership epoch issued for the scope; every grant at or below it is stale.
    #[must_use]
    pub const fn last_issued(&self) -> Option<OwnershipEpoch> {
        self.last_issued
    }
}

/// Why [`verify_restore`] returned no [`RestoreReadiness`].
#[derive(Debug, thiserror::Error)]
pub enum RestoreGateError<Cause: Error + Send + Sync + 'static> {
    #[error("retained restore authority unavailable")]
    Retained(#[source] Cause),
    #[error("restore refused: {0:?}")]
    Refused(RestoreRefusal),
}

/// Check `snapshot` against `authority`'s retained marks (`C-09`).
///
/// # Errors
/// [`RestoreGateError::Retained`] when `authority` fails, and
/// [`RestoreGateError::Refused`] when any mark differs or history is not reconciled.
pub async fn verify_restore<Authority: RetainedRestoreAuthority>(
    authority: &Authority,
    snapshot: &OwnedRestoreSnapshot,
) -> Result<RestoreReadiness, RestoreGateError<Authority::Error>> {
    let retained = authority
        .retained(snapshot)
        .await
        .map_err(RestoreGateError::Retained)?;
    retained
        .as_fence()
        .check(&snapshot.as_request())
        .map_err(RestoreGateError::Refused)?;
    Ok(RestoreReadiness {
        manifest: snapshot.manifest.clone(),
        scope: snapshot.scope.clone(),
        node: snapshot.node.clone(),
        last_issued: snapshot.last_issued,
    })
}

impl OwnedRestoreStream {
    fn as_stream(&self) -> RestoreStream<'_> {
        match self {
            Self::Volatile => RestoreStream::Volatile,
            Self::Durable { key, head } => RestoreStream::Durable {
                key: key.as_scope(),
                head: *head,
            },
        }
    }
}

impl OwnedCredentialScope {
    const fn as_scope(&self) -> CredentialScope<'_> {
        CredentialScope {
            deployment: &self.deployment,
            node: &self.node,
            issuer: &self.issuer,
        }
    }
}

impl OwnedExternalHistory {
    fn as_history(&self) -> ExternalHistory<'_> {
        match self {
            Self::Reconciled { manifest } => ExternalHistory::Reconciled {
                snapshot: SnapshotId(manifest.as_str()),
            },
            Self::Unresolved => ExternalHistory::Unresolved,
            Self::AcknowledgedLoss { manifest } => ExternalHistory::AcknowledgedLoss {
                snapshot: SnapshotId(manifest.as_str()),
            },
        }
    }
}

impl OwnedRestoreSnapshot {
    fn as_request(&self) -> RestoreRequest<'_> {
        RestoreRequest {
            snapshot: RestoreSnapshot {
                id: SnapshotId(self.manifest.as_str()),
                scope: RestoreScope {
                    placement: &self.scope,
                    node: &self.node,
                },
                last_issued: self.last_issued,
                stream: self.stream.as_stream(),
            },
            credential: RestoreCredential {
                scope: self.credential.scope.as_scope(),
                revision: self.credential.revision,
            },
        }
    }
}

impl RetainedRestore {
    fn as_fence(&self) -> SnapshotRestoreFence<'_> {
        match self {
            Self::Unavailable => SnapshotRestoreFence::Unavailable,
            Self::Current(head) => SnapshotRestoreFence::Current(RestoreHead {
                scope: RestoreScope {
                    placement: &head.scope,
                    node: &head.node,
                },
                last_issued: head.last_issued,
                stream: head.stream.as_stream(),
                credential: CredentialHead {
                    scope: head.credential.scope.as_scope(),
                    authority: head.credential.authority,
                },
                history: head.history.as_history(),
            }),
        }
    }
}
