use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;

use crate::domain::auth::{
    ActorName, AuthorityTime, DeploymentId, NodeAid, PrincipalAid, ProtocolName, RuntimeSessionId,
    ScopedActorId, TenantId,
};
use crate::placement::{
    Affinity, AuthorityView, Candidacy, Candidate, Durability, FamilyPolicy, FenceRefusal, Holder,
    Lease, Ownership, OwnershipEpoch, PlacementClaim, PlacementMode, PlacementPolicy,
    PlacementRefusal, PlacementRequest, PlacementScope, ReplicationMode, Resources,
};

mod constraints;
mod failover;
mod migration;
mod model;
mod restore;
mod shards;

fn positive(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(positive(value))
}

fn actor(name: &str) -> ScopedActorId {
    ScopedActorId {
        controller: "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse::<PrincipalAid>()
            .unwrap(),
        name: ActorName::try_from(Box::from(name)).unwrap(),
    }
}

fn scope() -> PlacementScope {
    PlacementScope {
        deployment: DeploymentId::try_from(Box::from("deployment")).unwrap(),
        tenant: TenantId::try_from(Box::from("tenant")).unwrap(),
        actor: actor("writer"),
    }
}

fn holder(node: &str, runtime: &str) -> Holder {
    Holder {
        node: match node {
            "assigned" => "EGFzc2lnbmVkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "left" => "EGxlZnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "new-node" => "EG5ldy1ub2RlAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "node" => "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "old-node" => "EG9sZC1ub2RlAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "other-node" => "EG90aGVyLW5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "right" => "EHJpZ2h0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "target" => "EHRhcmdldAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            "wrong-node" => "EHdyb25nLW5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            _ => panic!("unknown placement fixture node {node}"),
        }
        .parse::<NodeAid>()
        .unwrap(),
        runtime: RuntimeSessionId::try_from(Box::from(runtime)).unwrap(),
    }
}

fn view<'row>(
    scope: &'row PlacementScope,
    ownership: &'row Ownership,
    now: u64,
) -> AuthorityView<'row> {
    AuthorityView::Current {
        scope,
        ownership,
        now: AuthorityTime(now),
    }
}

struct Admission {
    family: FamilyPolicy,
    protocols: BTreeSet<ProtocolName>,
    occupants: BTreeMap<ScopedActorId, Affinity>,
}

impl Admission {
    fn new(term: u64) -> Self {
        let protocol = ProtocolName::try_from(Box::from("command")).unwrap();
        Self {
            protocols: BTreeSet::from([protocol.clone()]),
            family: FamilyPolicy {
                protocol,
                durability: Durability::Volatile,
                resources: Resources {
                    cpu_millis: 0,
                    memory_bytes: 0,
                },
                lease_term: positive(term),
                replication: ReplicationMode::SingleWriter,
            },
            occupants: BTreeMap::new(),
        }
    }

    fn policy(&self) -> PlacementPolicy<'_> {
        PlacementPolicy {
            mode: PlacementMode::Automatic,
            family: &self.family,
            affinity: Affinity::default(),
        }
    }

    fn candidate<'input>(&'input self, holder: &'input Holder) -> Candidate<'input> {
        Candidate {
            holder,
            protocols: &self.protocols,
            durability: Durability::Volatile,
            available: self.family.resources,
            occupants: &self.occupants,
        }
    }

    fn candidacy<'input>(
        &'input self,
        policy: &'input PlacementPolicy<'input>,
        holder: &'input Holder,
    ) -> Candidacy<'input> {
        Candidacy {
            policy,
            candidate: self.candidate(holder),
        }
    }
}

#[test]
fn delayed_requests_from_a_prior_session_cannot_change_the_reacquired_row() {
    let scope = scope();
    let old_holder = holder("node", "before-restart");
    let new_holder = holder("node", "after-restart");
    let admission = Admission::new(10);
    let policy = admission.policy();

    let first = view(&scope, &Ownership::Unassigned, 0)
        .decide(PlacementRequest::Acquire(
            admission.candidacy(&policy, &old_holder),
        ))
        .unwrap();
    let old = view(&scope, &first, 0).grant().unwrap().into_claim();
    let current = view(&scope, &first, 10)
        .decide(PlacementRequest::Acquire(
            admission.candidacy(&policy, &new_holder),
        ))
        .unwrap();
    let authority = view(&scope, &current, 10);
    let expected = PlacementClaim {
        scope: scope.clone(),
        holder: new_holder,
        epoch: epoch(2),
    };

    for request in [
        PlacementRequest::Release(&old),
        PlacementRequest::Renew {
            claim: &old,
            term: positive(15),
        },
    ] {
        let refusal = authority.decide(request).unwrap_err();
        let PlacementRefusal::Fence(FenceRefusal::Epoch(mismatch)) = refusal else {
            panic!("expected stale epoch, got {refusal:?}");
        };
        assert_eq!(mismatch.offered(), epoch(1));
        assert_eq!(mismatch.current(), Some(epoch(2)));
        let grant = authority.grant().unwrap();
        assert_eq!(grant.claim(), &expected);
        assert_eq!(grant.expires_at(), AuthorityTime(20));
    }

    let wrong_session = PlacementClaim {
        epoch: expected.epoch,
        ..old
    };
    let replacement = holder("other-node", "replacement");
    let check = authority.check(&wrong_session);
    assert_eq!(check, Err(FenceRefusal::WrongHolder));
    for request in [
        PlacementRequest::Release(&wrong_session),
        PlacementRequest::Renew {
            claim: &wrong_session,
            term: positive(15),
        },
        PlacementRequest::Supersede {
            expected: &wrong_session,
            replacement: admission.candidacy(&policy, &replacement),
        },
    ] {
        let refusal = authority.decide(request);
        assert_eq!(
            refusal,
            Err(PlacementRefusal::Fence(FenceRefusal::WrongHolder))
        );
        let grant = authority.grant().unwrap();
        assert_eq!(grant.claim(), &expected);
        assert_eq!(grant.expires_at(), AuthorityTime(20));
    }
}

#[test]
fn fence_refusals_identify_the_first_failed_check() {
    let scope = scope();
    let owner = holder("node", "session");
    let replacement = holder("other-node", "other-session");
    let mut admission = Admission::new(10);
    admission.protocols.clear();
    let policy = admission.policy();
    let held = Ownership::Held(Lease::from_stored(owner.clone(), epoch(7), positive(4)));
    let vacant = Ownership::Vacant(epoch(7));
    let mut claim = PlacementClaim {
        scope: scope.clone(),
        holder: owner,
        epoch: epoch(7),
    };

    let expired = view(&scope, &held, 4);
    let mut alternatives = [scope.clone(), scope.clone(), scope.clone(), scope.clone()];
    alternatives[0].tenant = TenantId::try_from(Box::from("other-tenant")).unwrap();
    alternatives[1].deployment = DeploymentId::try_from(Box::from("other-deployment")).unwrap();
    alternatives[2].actor = actor("other-actor");
    alternatives[3].actor.controller = "DG90aGVyLWNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAA"
        .parse::<PrincipalAid>()
        .unwrap();
    for other in alternatives {
        let grant = view(&other, &held, 3).grant().unwrap();
        assert_eq!(grant.claim().epoch, epoch(7));
        let actual = view(&scope, &held, 3).check(grant.claim());
        assert_eq!(actual, Err(FenceRefusal::WrongScope));
        let actual = expired.check(grant.claim());
        assert_eq!(actual, Err(FenceRefusal::WrongScope));
        let actual = view(&scope, &vacant, 4).check(grant.claim());
        assert_eq!(actual, Err(FenceRefusal::WrongScope));
    }

    let offered = epoch(6);
    let mismatch = offered.check(Some(epoch(7))).unwrap_err();
    claim.epoch = offered;
    claim.holder = holder("wrong-node", "wrong-session");
    let cases = [
        (AuthorityView::Unavailable, FenceRefusal::Unavailable),
        (
            view(&scope, &Ownership::Unassigned, 4),
            FenceRefusal::Vacant { last_issued: None },
        ),
        (
            view(&scope, &vacant, 4),
            FenceRefusal::Vacant {
                last_issued: Some(epoch(7)),
            },
        ),
        (view(&scope, &held, 4), FenceRefusal::Epoch(mismatch)),
    ];
    for (authority, first) in cases {
        let check = authority.check(&claim).unwrap_err();
        assert_eq!(check, first);
        let supersede = authority.decide(PlacementRequest::Supersede {
            expected: &claim,
            replacement: admission.candidacy(&policy, &replacement),
        });
        assert_eq!(supersede, Err(PlacementRefusal::Fence(first)));
    }

    claim.epoch = epoch(7);
    for wrong_holder in [
        holder("wrong-node", "session"),
        holder("node", "wrong-session"),
    ] {
        claim.holder = wrong_holder;
        let actual = expired.check(&claim);
        assert_eq!(actual, Err(FenceRefusal::WrongHolder));
    }
    claim.holder = holder("node", "session");
    let prior = expired.decide(PlacementRequest::Supersede {
        expected: &claim,
        replacement: admission.candidacy(&policy, &replacement),
    });
    assert_eq!(
        prior,
        Err(PlacementRefusal::Fence(FenceRefusal::Expired {
            at: AuthorityTime(4)
        }))
    );
    let grant = expired.grant();
    assert_eq!(
        grant,
        Err(FenceRefusal::Expired {
            at: AuthorityTime(4)
        })
    );
    let actual = view(&scope, &held, 3).check(&claim);
    assert_eq!(actual, Ok(()));
}

#[test]
fn exhausted_epoch_preserves_live_authority_and_the_released_floor() {
    let scope = scope();
    let owner = holder("node", "session");
    let replacement = holder("node", "fresh");
    let mut admission = Admission::new(12);
    admission.protocols.clear();
    let eligible = Admission::new(12);
    let eligible_policy = eligible.policy();
    let policy = admission.policy();
    let max = u64::MAX;
    let held = Ownership::Held(Lease::from_stored(owner.clone(), epoch(max), positive(max)));
    let authority = view(&scope, &held, max - 2);
    let lease = match &held {
        Ownership::Held(lease) => lease,
        row => panic!("expected restored lease, got {row:?}"),
    };
    assert_eq!(lease.epoch(), epoch(max));
    assert_eq!(lease.expires_at(), AuthorityTime(max));
    assert_eq!(lease.holder(), &owner);
    let grant = authority.grant().unwrap();
    let claim = grant.claim();
    let checked = authority.check(claim);
    assert_eq!(checked, Ok(()));
    let acquire = authority.decide(PlacementRequest::Acquire(
        admission.candidacy(&policy, &owner),
    ));
    assert_eq!(
        acquire,
        Err(PlacementRefusal::Held {
            epoch: epoch(max),
            expires_at: AuthorityTime(max)
        })
    );

    for (candidate, wanted) in [
        (
            admission.candidacy(&policy, &owner),
            PlacementRefusal::SameHolder,
        ),
        (
            admission.candidacy(&policy, &replacement),
            PlacementRefusal::Ineligible(crate::placement::EligibilityRefusal::Protocol),
        ),
        (
            eligible.candidacy(&eligible_policy, &replacement),
            PlacementRefusal::EpochExhausted,
        ),
    ] {
        let actual = authority.decide(PlacementRequest::Supersede {
            expected: claim,
            replacement: candidate,
        });
        assert_eq!(actual, Err(wanted));
    }
    let vacant = authority.decide(PlacementRequest::Release(claim)).unwrap();
    assert_eq!(vacant, Ownership::Vacant(epoch(max)));
    for row in [&held, &vacant] {
        let observed = view(&scope, row, max);
        let actual = observed.decide(PlacementRequest::Acquire(
            admission.candidacy(&policy, &replacement),
        ));
        assert_eq!(
            actual,
            Err(PlacementRefusal::Ineligible(
                crate::placement::EligibilityRefusal::Protocol
            ))
        );
        let actual = observed.decide(PlacementRequest::Acquire(
            eligible.candidacy(&eligible_policy, &replacement),
        ));
        assert_eq!(actual, Err(PlacementRefusal::EpochExhausted));
    }
}

#[test]
fn lease_deadlines_never_wrap_and_renewal_must_extend_the_exact_lease() {
    let scope = scope();
    let owner = holder("node", "session");
    let next = holder("other-node", "other-session");
    let admission = Admission::new(2);
    let policy = admission.policy();
    let unassigned = view(&scope, &Ownership::Unassigned, u64::MAX - 1);
    let actual = unassigned.decide(PlacementRequest::Acquire(
        admission.candidacy(&policy, &owner),
    ));
    assert_eq!(actual, Err(PlacementRefusal::ExpiryOverflow));

    let max = u64::MAX;
    let row = Ownership::Held(Lease::from_stored(
        owner.clone(),
        epoch(42),
        positive(max - 1),
    ));
    let authority = view(&scope, &row, max - 3);
    let claim = authority.grant().unwrap().into_claim();
    let wrong_session = PlacementClaim {
        holder: holder("node", "wrong-session"),
        ..claim.clone()
    };
    let refused = authority.decide(PlacementRequest::Renew {
        claim: &wrong_session,
        term: positive(4),
    });
    assert_eq!(
        refused,
        Err(PlacementRefusal::Fence(FenceRefusal::WrongHolder))
    );

    for (term, expected) in [
        (
            1,
            PlacementRefusal::ExpiryNotExtended {
                current: AuthorityTime(max - 1),
                proposed: AuthorityTime(max - 2),
            },
        ),
        (
            2,
            PlacementRefusal::ExpiryNotExtended {
                current: AuthorityTime(max - 1),
                proposed: AuthorityTime(max - 1),
            },
        ),
        (4, PlacementRefusal::ExpiryOverflow),
    ] {
        let actual = authority.decide(PlacementRequest::Renew {
            claim: &claim,
            term: positive(term),
        });
        assert_eq!(actual, Err(expected));
    }
    let renewed = authority
        .decide(PlacementRequest::Renew {
            claim: &claim,
            term: positive(3),
        })
        .unwrap();
    let before = view(&scope, &row, max - 2).grant().unwrap();
    assert_eq!(before.expires_at(), AuthorityTime(max - 1));
    let extended = view(&scope, &renewed, max - 1).grant().unwrap();
    assert_eq!(extended.claim(), &claim);
    assert_eq!(extended.expires_at(), AuthorityTime(max));
    let long = Admission::new(4);
    let long_policy = long.policy();
    let transfer = authority.decide(PlacementRequest::Supersede {
        expected: &claim,
        replacement: long.candidacy(&long_policy, &next),
    });
    assert_eq!(transfer, Err(PlacementRefusal::ExpiryOverflow));
}
