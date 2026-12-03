use proptest::prelude::*;

use crate::domain::auth::{DeploymentId, IssuerAuthority, NodeAid, PrincipalAid, TenantId};
use crate::domain::durable::{StreamHead, StreamScope, StreamVersion};
use crate::placement::{
    CredentialHead, CredentialScope, ExternalHistory, FenceRefusal, Lease, Ownership,
    PlacementClaim, PlacementRefusal, PlacementRequest, PlacementScope, RestoreCredential,
    RestoreHead, RestoreRefusal, RestoreRequest, RestoreScope, RestoreSnapshot, RestoreStream,
    SnapshotId, SnapshotRestoreFence,
};

use super::{actor, epoch, holder, positive, scope, view};

const MANIFEST: SnapshotId<'static> = SnapshotId("restored-manifest");
const OTHER_MANIFEST: SnapshotId<'static> = SnapshotId("other-manifest");
const EMPTY_MANIFEST: SnapshotId<'static> = SnapshotId("empty-manifest");
const VOLATILE_MANIFEST: SnapshotId<'static> = SnapshotId("volatile-manifest");
const STREAM: StreamScope<'static> = StreamScope::new("deployment", "family", b"entity");

struct Restore {
    placement: PlacementScope,
    node: NodeAid,
}

impl Restore {
    fn new() -> Self {
        Self {
            placement: scope(),
            node: holder("node", "startup").node,
        }
    }

    fn scope(&self) -> RestoreScope<'_> {
        RestoreScope {
            placement: &self.placement,
            node: &self.node,
        }
    }

    fn credential_scope(&self) -> CredentialScope<'_> {
        CredentialScope {
            deployment: &self.placement.deployment,
            node: &self.node,
            issuer: &self.placement.actor.controller,
        }
    }

    fn request(&self) -> RestoreRequest<'_> {
        RestoreRequest {
            snapshot: RestoreSnapshot {
                id: MANIFEST,
                scope: self.scope(),
                last_issued: Some(epoch(3)),
                stream: durable(STREAM, Some(7), 11),
            },
            credential: RestoreCredential {
                scope: self.credential_scope(),
                revision: 4,
            },
        }
    }

    fn head(&self) -> RestoreHead<'_> {
        RestoreHead {
            scope: self.scope(),
            last_issued: Some(epoch(3)),
            stream: durable(STREAM, Some(7), 11),
            credential: CredentialHead {
                scope: self.credential_scope(),
                authority: IssuerAuthority::Active { revision: 4 },
            },
            history: ExternalHistory::Reconciled { snapshot: MANIFEST },
        }
    }
}

fn durable(key: StreamScope<'_>, generation: Option<u64>, version: u64) -> RestoreStream<'_> {
    RestoreStream::Durable {
        key,
        head: StreamHead::new(generation.map(epoch), StreamVersion::new(version)),
    }
}

#[test]
fn matching_counters_do_not_reconcile_another_manifest() {
    let restore = Restore::new();
    let request = restore.request();
    for (history, expected) in [
        (
            ExternalHistory::Reconciled {
                snapshot: OTHER_MANIFEST,
            },
            Err(RestoreRefusal::WrongHistorySnapshot),
        ),
        (
            ExternalHistory::AcknowledgedLoss {
                snapshot: OTHER_MANIFEST,
            },
            Err(RestoreRefusal::WrongHistorySnapshot),
        ),
        (
            ExternalHistory::AcknowledgedLoss { snapshot: MANIFEST },
            Err(RestoreRefusal::AcknowledgedLoss),
        ),
        (
            ExternalHistory::Unresolved,
            Err(RestoreRefusal::UnresolvedHistory),
        ),
        (ExternalHistory::Reconciled { snapshot: MANIFEST }, Ok(())),
    ] {
        let authority = SnapshotRestoreFence::Current(RestoreHead {
            history,
            ..restore.head()
        });
        let result = authority.check(&request);
        assert_eq!(result, expected);
    }
}

#[test]
fn restore_requires_independent_authority_even_when_every_mark_is_explicitly_empty() {
    let restore = Restore::new();
    let mut request = restore.request();
    request.snapshot.id = EMPTY_MANIFEST;
    request.snapshot.last_issued = None;
    request.snapshot.stream = durable(STREAM, None, 0);
    let unavailable = SnapshotRestoreFence::Unavailable.check(&request);
    assert_eq!(unavailable, Err(RestoreRefusal::Unavailable));

    let empty = SnapshotRestoreFence::Current(RestoreHead {
        last_issued: None,
        stream: durable(STREAM, None, 0),
        history: ExternalHistory::Reconciled {
            snapshot: EMPTY_MANIFEST,
        },
        ..restore.head()
    });
    let verified = empty.check(&request);
    assert_eq!(verified, Ok(()));

    request.snapshot.id = OTHER_MANIFEST;
    request.snapshot.stream = durable(STREAM, None, 1);
    let version = empty.check(&request);
    assert_eq!(
        version,
        Err(RestoreRefusal::StreamVersion {
            restored: StreamVersion::new(1),
            current: StreamVersion::EMPTY,
        })
    );
}

#[test]
fn restore_compares_deployment_tenant_actor_and_node_before_placement_epoch() {
    let restore = Restore::new();
    let original = &restore.placement;
    let other_deployment = DeploymentId::try_from(Box::from("other-deployment")).unwrap();
    let other_tenant = TenantId::try_from(Box::from("other-tenant")).unwrap();
    let other_node = holder("other-node", "startup").node;
    let placements = [
        PlacementScope {
            deployment: other_deployment,
            ..original.clone()
        },
        PlacementScope {
            tenant: other_tenant,
            ..original.clone()
        },
        PlacementScope {
            actor: actor("other-actor"),
            ..original.clone()
        },
    ];
    let current = SnapshotRestoreFence::Current(restore.head());
    for scope in placements
        .iter()
        .map(|placement| RestoreScope {
            placement,
            node: &restore.node,
        })
        .chain([RestoreScope {
            placement: original,
            node: &other_node,
        }])
    {
        let mut request = restore.request();
        request.snapshot.scope = scope;
        request.snapshot.last_issued = None;
        let result = current.check(&request);
        assert_eq!(result, Err(RestoreRefusal::WrongScope));
    }
}

#[test]
fn stream_key_and_kind_take_precedence_over_stream_marks() {
    let restore = Restore::new();
    let mut request = restore.request();
    let current = SnapshotRestoreFence::Current(restore.head());
    for key in [
        StreamScope::new("other-deployment", "family", b"entity"),
        StreamScope::new("deployment", "other-family", b"entity"),
        StreamScope::new("deployment", "family", b"other-entity"),
    ] {
        for (generation, version) in [(6, 10), (7, 11)] {
            request.snapshot.stream = durable(key, Some(generation), version);
            let result = current.check(&request);
            assert_eq!(result, Err(RestoreRefusal::WrongStreamKey));
        }
    }
    let volatile = SnapshotRestoreFence::Current(RestoreHead {
        stream: RestoreStream::Volatile,
        history: ExternalHistory::Reconciled {
            snapshot: VOLATILE_MANIFEST,
        },
        ..restore.head()
    });
    let result = volatile.check(&request);
    assert_eq!(result, Err(RestoreRefusal::WrongStreamKind));
    let mut request = restore.request();
    request.snapshot.id = VOLATILE_MANIFEST;
    request.snapshot.stream = RestoreStream::Volatile;
    let result = current.check(&request);
    assert_eq!(result, Err(RestoreRefusal::WrongStreamKind));
    let result = volatile.check(&request);
    assert_eq!(result, Ok(()));
}

#[test]
fn credential_must_match_selected_issuer_and_the_restored_node_and_deployment() {
    let restore = Restore::new();
    let expected = restore.credential_scope();
    let other_deployment = DeploymentId::try_from(Box::from("other-deployment")).unwrap();
    let other_node = holder("other-node", "startup").node;
    let other_issuer = "DG90aGVyLWlzc3VlcgAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let current = SnapshotRestoreFence::Current(restore.head());
    for scope in [
        CredentialScope {
            deployment: &other_deployment,
            ..expected
        },
        CredentialScope {
            node: &other_node,
            ..expected
        },
        CredentialScope {
            issuer: &other_issuer,
            ..expected
        },
    ] {
        let mut request = restore.request();
        request.credential.scope = scope;
        let result = current.check(&request);
        assert_eq!(result, Err(RestoreRefusal::WrongCredentialScope));
    }

    // Even matching credential observations cannot change the deployment or node under restore.
    for scope in [
        CredentialScope {
            deployment: &other_deployment,
            ..expected
        },
        CredentialScope {
            node: &other_node,
            ..expected
        },
    ] {
        let mut request = restore.request();
        request.credential.scope = scope;
        let current = SnapshotRestoreFence::Current(RestoreHead {
            credential: CredentialHead {
                scope,
                authority: IssuerAuthority::Active { revision: 4 },
            },
            ..restore.head()
        });
        let result = current.check(&request);
        assert_eq!(result, Err(RestoreRefusal::WrongCredentialScope));
    }
}

#[test]
fn revoked_credential_cannot_restore_a_matching_snapshot() {
    let restore = Restore::new();
    let current = SnapshotRestoreFence::Current(RestoreHead {
        credential: CredentialHead {
            scope: restore.credential_scope(),
            authority: IssuerAuthority::Revoked,
        },
        history: ExternalHistory::Unresolved,
        ..restore.head()
    });
    let result = current.check(&restore.request());
    assert_eq!(result, Err(RestoreRefusal::CredentialRevoked));
}

#[test]
fn stream_refusal_precedes_revision_and_credential_scope_precedes_revocation() {
    let restore = Restore::new();
    let mut request = restore.request();
    request.snapshot.stream = durable(STREAM, Some(6), 11);
    request.credential.revision = 3;
    let current = SnapshotRestoreFence::Current(restore.head());
    let result = current.check(&request);
    assert_eq!(
        result,
        Err(RestoreRefusal::StreamEpoch {
            restored: Some(epoch(6)),
            current: Some(epoch(7))
        })
    );

    let other_issuer = "DG90aGVyLWlzc3VlcgAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    let mut request = restore.request();
    request.credential.scope.issuer = &other_issuer;
    let revoked = SnapshotRestoreFence::Current(RestoreHead {
        credential: CredentialHead {
            scope: restore.credential_scope(),
            authority: IssuerAuthority::Revoked,
        },
        ..restore.head()
    });
    let result = revoked.check(&request);
    assert_eq!(result, Err(RestoreRefusal::WrongCredentialScope));
}

proptest! {
    #[test]
    fn placement_epoch_must_match_exactly_before_any_other_check(mark in 2u64..=u64::MAX - 1) {
        let restore = Restore::new();
        let current = SnapshotRestoreFence::Current(RestoreHead {
            last_issued: Some(epoch(mark)),
            ..restore.head()
        });
        for offered in [None, Some(epoch(mark - 1)), Some(epoch(mark + 1))] {
            let mut request = restore.request();
            request.snapshot.last_issued = offered;
            request.snapshot.stream = RestoreStream::Volatile;
            let result = current.check(&request);
            prop_assert_eq!(
                result,
                Err(RestoreRefusal::PlacementEpoch { restored: offered, current: Some(epoch(mark)) })
            );
        }
    }

    #[test]
    fn stream_epoch_and_version_each_require_independent_exact_equality(
        generation in 2u64..=u64::MAX - 1,
        version in 1u64..=u64::MAX - 1,
    ) {
        let restore = Restore::new();
        let current = SnapshotRestoreFence::Current(RestoreHead {
            stream: durable(STREAM, Some(generation), version),
            ..restore.head()
        });
        let mut request = restore.request();
        for offered in [None, Some(generation - 1), Some(generation + 1)] {
            request.snapshot.stream = durable(STREAM, offered, version - 1);
            let result = current.check(&request);
            prop_assert_eq!(result, Err(RestoreRefusal::StreamEpoch {
                restored: offered.map(epoch),
                current: Some(epoch(generation)),
            }));
        }
        for offered in [version - 1, version + 1] {
            request.snapshot.stream = durable(STREAM, Some(generation), offered);
            let result = current.check(&request);
            prop_assert_eq!(result, Err(RestoreRefusal::StreamVersion {
                restored: StreamVersion::new(offered),
                current: StreamVersion::new(version),
            }));
        }
        request.snapshot.stream = durable(STREAM, Some(generation), version);
        let result = current.check(&request);
        prop_assert_eq!(result, Ok(()));
    }

    #[test]
    fn revision_must_match_even_with_current_placement_and_stream(revision in 1u64..=u64::MAX - 1) {
        let restore = Restore::new();
        let current = SnapshotRestoreFence::Current(RestoreHead {
            credential: CredentialHead {
                scope: restore.credential_scope(),
                authority: IssuerAuthority::Active { revision },
            },
            history: ExternalHistory::Unresolved,
            ..restore.head()
        });
        for offered in [revision - 1, revision + 1] {
            let mut request = restore.request();
            request.credential.revision = offered;
            let result = current.check(&request);
            prop_assert_eq!(result, Err(RestoreRefusal::CredentialRevision { offered, current: revision }));
        }
    }
}

#[test]
fn stale_backup_stays_refused_across_renewal_and_outstanding_effect_reconciliation() {
    let restore = Restore::new();
    let mut request = restore.request();
    request.snapshot.stream = durable(STREAM, Some(6), 10);
    let current = SnapshotRestoreFence::Current(RestoreHead {
        history: ExternalHistory::Unresolved,
        ..restore.head()
    });
    let stale = current.check(&request);
    assert_eq!(
        stale,
        Err(RestoreRefusal::StreamEpoch {
            restored: Some(epoch(6)),
            current: Some(epoch(7)),
        })
    );

    let prior = PlacementClaim {
        scope: restore.placement.clone(),
        holder: holder("node", "snapshot-runtime"),
        epoch: epoch(2),
    };
    let row = Ownership::Held(Lease::from_stored(
        holder("node", "current-runtime"),
        epoch(3),
        positive(100),
    ));
    let authority = view(&restore.placement, &row, 50);
    let renewal = authority.decide(PlacementRequest::Renew {
        claim: &prior,
        term: positive(100),
    });
    let Err(PlacementRefusal::Fence(FenceRefusal::Epoch(mismatch))) = renewal else {
        panic!("expected the stale renewal to be fenced: {renewal:?}");
    };
    assert_eq!(mismatch.offered(), epoch(2));
    assert_eq!(mismatch.current(), Some(epoch(3)));

    // A different authenticated image catches up without settling the outstanding effect.
    let mut caught_up = restore.request();
    caught_up.snapshot.id = OTHER_MANIFEST;
    let unresolved = current.check(&caught_up);
    assert_eq!(unresolved, Err(RestoreRefusal::UnresolvedHistory));

    let old_history = SnapshotRestoreFence::Current(restore.head());
    let mismatched = old_history.check(&caught_up);
    assert_eq!(mismatched, Err(RestoreRefusal::WrongHistorySnapshot));
    let retained = SnapshotRestoreFence::Current(RestoreHead {
        history: ExternalHistory::Reconciled {
            snapshot: OTHER_MANIFEST,
        },
        ..restore.head()
    });
    let verified = retained.check(&caught_up);
    assert_eq!(verified, Ok(()));
    let old_fence = authority.check(&prior);
    assert_eq!(old_fence, Err(FenceRefusal::Epoch(mismatch)));
}
