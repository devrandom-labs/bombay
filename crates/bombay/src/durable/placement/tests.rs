use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};

use crate::domain::placement::{AdmissionRefusal, LeaseLossRestriction, OwnershipLoss};
use crate::ports::identity::{
    ActorName, DeploymentId, ProtocolName, RuntimeSessionId, ScopedActorId, TenantId,
};

use super::{
    Affinity, Assignment, AssignmentError, AuthorityTime, AuthorityView, Candidacy, Candidate,
    Durability, EligibilityRefusal, FamilyPolicy, FenceRefusal, Holder, HostingEpoch, Lease,
    MigrationId, Ownership, PeerHealth, PlacementClaim, PlacementMode, PlacementPolicy,
    PlacementRead, PlacementReadError, PlacementRefusal, PlacementRequest, PlacementRow,
    PlacementScope, ReplicationMode, Resources, SourceFreeze,
};

fn positive(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive fixture value")
}

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(positive(value))
}

fn holder(runtime: &str) -> Holder {
    Holder {
        node: "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("fixture node"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(runtime)).expect("fixture session"),
    }
}

fn writer() -> PlacementClaim {
    PlacementClaim {
        scope: PlacementScope {
            deployment: DeploymentId::try_from(Box::<str>::from("deployment")).expect("deployment"),
            tenant: TenantId::try_from(Box::<str>::from("tenant")).expect("tenant"),
            actor: ScopedActorId {
                controller: "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
                    .parse()
                    .expect("controller"),
                name: ActorName::try_from(Box::<str>::from("writer")).expect("actor"),
            },
        },
        holder: holder("current"),
        epoch: epoch(5),
    }
}

fn held(claim: &PlacementClaim, now: u64, expires_at: u64) -> PlacementRow {
    PlacementRow {
        scope: claim.scope.clone(),
        ownership: Ownership::Held(Lease::from_stored(
            claim.holder.clone(),
            claim.epoch,
            positive(expires_at),
        )),
        now: AuthorityTime(now),
    }
}

fn authority(row: &PlacementRow) -> AuthorityView<'_> {
    AuthorityView::Current {
        scope: &row.scope,
        ownership: &row.ownership,
        now: row.now,
    }
}

struct Candidates {
    family: FamilyPolicy,
    protocols: BTreeSet<ProtocolName>,
    occupants: BTreeMap<ScopedActorId, Affinity>,
}

impl Candidates {
    fn new(durability: Durability) -> Self {
        let protocol = ProtocolName::try_from(Box::<str>::from("command")).expect("protocol");
        Self {
            protocols: BTreeSet::from([protocol.clone()]),
            family: FamilyPolicy {
                protocol,
                durability,
                resources: Resources {
                    cpu_millis: 1,
                    memory_bytes: 1,
                },
                lease_term: positive(10),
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

    fn candidacy<'a>(
        &'a self,
        policy: &'a PlacementPolicy<'a>,
        target: &'a Holder,
        durability: Durability,
    ) -> Candidacy<'a> {
        Candidacy {
            policy,
            candidate: Candidate {
                holder: target,
                protocols: &self.protocols,
                durability,
                available: self.family.resources,
                occupants: &self.occupants,
            },
        }
    }
}

#[test]
fn supersede_keeps_the_exact_predecessor_scope_and_target_session() {
    let source = writer();
    let row = held(&source, 10, 30);
    let authority = authority(&row);
    let replacement = holder("replacement");
    let candidates = Candidates::new(Durability::Durable);
    let policy = candidates.policy();
    let candidacy = || candidates.candidacy(&policy, &replacement, Durability::Durable);

    let mut foreign = source.clone();
    foreign.scope.actor.name = ActorName::try_from(Box::<str>::from("other")).expect("other scope");
    let wrong_scope = Assignment::new(
        &authority,
        PlacementRequest::Supersede {
            expected: &foreign,
            replacement: candidacy(),
        },
        Some(source.epoch),
    );
    assert!(matches!(
        wrong_scope,
        Err(AssignmentError::Authority(PlacementRefusal::Fence(
            FenceRefusal::WrongScope
        )))
    ));

    let wrong_prior = Assignment::new(
        &authority,
        PlacementRequest::Supersede {
            expected: &source,
            replacement: candidacy(),
        },
        Some(epoch(4)),
    );
    assert!(
        matches!(wrong_prior, Err(AssignmentError::InboxEpoch { expected: Some(expected), observed: Some(observed) })
        if expected == source.epoch && observed == epoch(4))
    );

    let reservation = Assignment::new(
        &authority,
        PlacementRequest::Supersede {
            expected: &source,
            replacement: candidacy(),
        },
        Some(source.epoch),
    )
    .expect("exact predecessor");
    let Err(reservation) = reservation.confirm(source.epoch) else {
        panic!("the predecessor epoch cannot acknowledge the transfer");
    };
    let target = PlacementClaim {
        scope: source.scope.clone(),
        holder: replacement,
        epoch: epoch(6),
    };
    assert_eq!(reservation.prior(), Some(source.epoch));
    assert_eq!(reservation.source(), Some(&source.holder));
    assert_eq!(reservation.target(), &target);

    let confirmed = reservation
        .confirm(epoch(6))
        .expect("the store acknowledged the successor");
    assert_eq!(confirmed.claim, target);
    assert_eq!(confirmed.ownership, held(&target, 10, 20).ownership);
}

#[test]
fn acquire_checks_durability_and_preserves_an_expired_or_vacant_predecessor() {
    let source = writer();
    let target = holder("next");
    let candidates = Candidates::new(Durability::Durable);
    let policy = candidates.policy();
    let request =
        |capability| PlacementRequest::Acquire(candidates.candidacy(&policy, &target, capability));
    let expired = held(&source, 30, 30);
    let vacant = PlacementRow {
        scope: source.scope.clone(),
        ownership: Ownership::Vacant(source.epoch),
        now: AuthorityTime(30),
    };

    for row in [&expired, &vacant] {
        let current = authority(row);
        let rejected = Assignment::new(&current, request(Durability::Volatile), Some(source.epoch));
        assert!(matches!(
            rejected,
            Err(AssignmentError::Authority(PlacementRefusal::Ineligible(
                EligibilityRefusal::Durability
            )))
        ));
        let missing = Assignment::new(&current, request(Durability::Durable), None);
        assert!(
            matches!(missing, Err(AssignmentError::InboxEpoch { expected: Some(prior), observed: None })
            if prior == source.epoch)
        );
        let admitted = Assignment::new(&current, request(Durability::Durable), Some(source.epoch))
            .expect("exact predecessor permits acquisition");
        assert_eq!(admitted.prior(), Some(source.epoch));
        assert_eq!(admitted.target().epoch, epoch(6));
        assert_eq!(admitted.target().scope, source.scope);
    }

    let volatile = Candidates::new(Durability::Volatile);
    let volatile_policy = volatile.policy();
    let request = PlacementRequest::Acquire(volatile.candidacy(
        &volatile_policy,
        &target,
        Durability::Durable,
    ));
    let wrong_family = Assignment::new(&authority(&vacant), request, Some(source.epoch));
    assert!(matches!(
        wrong_family,
        Err(AssignmentError::DurableFamilyRequired)
    ));
}

#[test]
fn a_lease_ends_at_expiry_even_without_a_successor() {
    let source = writer();
    let read = PlacementRead::open(held(&source, 30, 30), source.clone()).expect("exact scope");
    let observed = read.check(PeerHealth::new(source));
    assert_eq!(
        observed.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::LeaseEnded,
            authority: Err(FenceRefusal::Expired {
                at: AuthorityTime(30)
            }),
        }
    );
    assert_eq!(
        observed.health.loss(),
        Some(OwnershipLoss::LeaseExpired {
            at: AuthorityTime(30)
        })
    );
}

#[test]
fn source_gate_and_authority_unavailability_keep_their_own_causes() {
    let source = writer();
    let target = holder("next");
    let token = positive(7);
    let freeze = SourceFreeze::new(token, source.clone(), target).expect("distinct target");
    let read = PlacementRead::frozen(held(&source, 10, 30), freeze).expect("exact scope");
    let frozen = read.check(PeerHealth::new(source.clone()));
    assert_eq!(
        frozen.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::Frozen(MigrationId::new(token)),
            authority: Ok(()),
        }
    );

    let no_source = PlacementRead::source_unavailable(held(&source, 11, 30)).check(frozen.health);
    assert_eq!(
        no_source.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::GateUnavailable,
            authority: Ok(()),
        }
    );

    let no_authority = PlacementRead::unavailable().check(no_source.health);
    assert_eq!(
        no_authority.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::Authority,
            authority: Err(FenceRefusal::Unavailable),
        }
    );
}

#[test]
fn a_source_must_match_the_scope_and_session() {
    let source = writer();
    let mut wrong_scope = source.clone();
    wrong_scope.scope.actor.name =
        ActorName::try_from(Box::<str>::from("other")).expect("another scope");
    let target = holder("next");
    let wrong_open = PlacementRead::open(held(&source, 10, 30), wrong_scope.clone());
    assert!(matches!(wrong_open, Err(PlacementReadError::WrongScope)));
    let freeze =
        SourceFreeze::new(positive(7), wrong_scope, target.clone()).expect("different holder");
    let wrong_frozen = PlacementRead::frozen(held(&source, 10, 30), freeze);
    assert!(matches!(wrong_frozen, Err(PlacementReadError::WrongScope)));
    let same_holder = SourceFreeze::new(positive(7), source.clone(), source.holder.clone());
    assert!(matches!(same_holder, Err(PlacementReadError::SameHolder)));

    let wrong_session = PlacementClaim {
        holder: target,
        ..source.clone()
    };
    let read = PlacementRead::open(held(&source, 10, 30), wrong_session).expect("the scopes agree");
    let observed = read.check(PeerHealth::new(source));
    assert_eq!(
        observed.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::WrongGate,
            authority: Ok(()),
        }
    );
}

#[test]
fn a_later_check_remembers_the_clock_and_a_regression_remains_blocked() {
    let source = writer();
    let read =
        |now| PlacementRead::open(held(&source, now, 30), source.clone()).expect("exact scope");
    let admitted = read(12).check(PeerHealth::new(source.clone()));
    assert_eq!(admitted.restriction, LeaseLossRestriction::Admit);
    let regressed = read(11).check(admitted.health);
    let blocked = LeaseLossRestriction::Blocked {
        reason: AdmissionRefusal::AuthorityRegression,
        authority: Ok(()),
    };
    assert_eq!(regressed.restriction, blocked);
    let later = read(13).check(regressed.health);
    assert_eq!(later.restriction, blocked);
}
