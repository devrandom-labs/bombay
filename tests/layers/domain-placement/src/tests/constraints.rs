use proptest::prelude::*;

use crate::domain::auth::{AuthorityTime, ProtocolName, ScopedActorId};
use crate::placement::{
    Affinity, Candidacy, Durability, EligibilityRefusal, FenceRefusal, Lease, Ownership,
    PlacementClaim, PlacementMode, PlacementRefusal, PlacementRequest, ReplicationMode, Resources,
};

use super::{Admission, actor, epoch, holder, positive, scope, view};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Rule {
    SelfWith,
    SelfApart,
    Conflict,
    AssignedNode,
    Replication,
    Protocol,
    Durability,
    Cpu,
    Memory,
    With,
    Apart,
    OccupantApart,
}

const RULES: [Rule; 12] = [
    Rule::SelfWith,
    Rule::SelfApart,
    Rule::Conflict,
    Rule::AssignedNode,
    Rule::Replication,
    Rule::Protocol,
    Rule::Durability,
    Rule::Cpu,
    Rule::Memory,
    Rule::With,
    Rule::Apart,
    Rule::OccupantApart,
];

struct Peers {
    conflict: [ScopedActorId; 2],
    required: [ScopedActorId; 2],
    excluded: [ScopedActorId; 2],
    excluding: [ScopedActorId; 2],
}

impl Peers {
    fn new() -> Self {
        Self {
            conflict: [actor("conflict-a"), actor("conflict-b")],
            required: [actor("required-a"), actor("required-b")],
            excluded: [actor("excluded-a"), actor("excluded-b")],
            excluding: [actor("excluding-a"), actor("excluding-b")],
        }
    }

    fn first_refusal(&self, rules: &[Rule]) -> Option<EligibilityRefusal<'_>> {
        let expected = [
            EligibilityRefusal::SelfAffinity,
            EligibilityRefusal::SelfAffinity,
            EligibilityRefusal::ConflictingAffinity(&self.conflict[0]),
            EligibilityRefusal::WrongNode,
            EligibilityRefusal::UnsupportedReplication,
            EligibilityRefusal::Protocol,
            EligibilityRefusal::Durability,
            EligibilityRefusal::Cpu,
            EligibilityRefusal::Memory,
            EligibilityRefusal::MissingAffinity(&self.required[0]),
            EligibilityRefusal::AntiAffinity(&self.excluded[0]),
            EligibilityRefusal::OccupantAntiAffinity(&self.excluding[0]),
        ];
        RULES
            .iter()
            .zip(expected)
            .find_map(|(rule, reason)| rules.contains(rule).then_some(reason))
    }
}

fn check_rules(rules: &[Rule]) {
    let scope = scope();
    let previous = holder("old-node", "old-session");
    let candidate = holder("new-node", "new-session");
    let mut admission = Admission::new(5);
    let peers = Peers::new();
    let mut affinity = Affinity::default();
    let mut mode = PlacementMode::Automatic;
    let available = Resources {
        cpu_millis: 4,
        memory_bytes: 1_024,
    };
    admission.family.resources = available;

    for rule in rules {
        match rule {
            Rule::SelfWith => {
                affinity.with.insert(scope.actor.clone());
            }
            Rule::SelfApart => {
                affinity.apart.insert(scope.actor.clone());
            }
            Rule::Conflict => {
                affinity.with.extend(peers.conflict.iter().rev().cloned());
                affinity.apart.extend(peers.conflict.iter().rev().cloned());
            }
            Rule::AssignedNode => {
                mode = PlacementMode::Static {
                    node: previous.node.clone(),
                }
            }
            Rule::Replication => admission.family.replication = ReplicationMode::MultiWriter,
            Rule::Protocol => {
                admission.protocols.clear();
                admission
                    .protocols
                    .insert(ProtocolName::try_from(Box::from("commands")).unwrap());
            }
            Rule::Durability => admission.family.durability = Durability::Durable,
            Rule::Cpu => admission.family.resources.cpu_millis = 5,
            Rule::Memory => admission.family.resources.memory_bytes = 1_025,
            Rule::With => affinity.with.extend(peers.required.iter().rev().cloned()),
            Rule::Apart => {
                for peer in peers.excluded.iter().rev() {
                    affinity.apart.insert(peer.clone());
                    admission
                        .occupants
                        .insert(peer.clone(), Affinity::default());
                }
            }
            Rule::OccupantApart => {
                for peer in peers.excluding.iter().rev() {
                    let mut peer_policy = Affinity::default();
                    peer_policy.apart.insert(scope.actor.clone());
                    admission.occupants.insert(peer.clone(), peer_policy);
                }
            }
        }
    }

    let mut policy = admission.policy();
    policy.mode = mode;
    policy.affinity = affinity;
    let candidacy = || {
        let mut input = admission.candidate(&candidate);
        input.available = available;
        Candidacy {
            policy: &policy,
            candidate: input,
        }
    };
    let row = Ownership::Held(Lease::from_stored(previous.clone(), epoch(3), positive(3)));
    let claim = PlacementClaim {
        scope: scope.clone(),
        holder: previous,
        epoch: epoch(3),
    };
    let acquire =
        view(&scope, &Ownership::Unassigned, 1).decide(PlacementRequest::Acquire(candidacy()));
    let held = view(&scope, &row, 1);
    let supersede = held.decide(PlacementRequest::Supersede {
        expected: &claim,
        replacement: candidacy(),
    });
    if let Some(refusal) = peers.first_refusal(rules) {
        let refused = Err(PlacementRefusal::Ineligible(refusal));
        assert_eq!(acquire, refused);
        assert_eq!(supersede, refused);
    } else {
        let acquired = acquire.unwrap();
        let superseded = supersede.unwrap();
        assert_eq!(
            acquired,
            Ownership::Held(Lease::from_stored(candidate.clone(), epoch(1), positive(6)))
        );
        assert_eq!(
            superseded,
            Ownership::Held(Lease::from_stored(candidate, epoch(4), positive(6)))
        );
    }
    let observed = held.grant().unwrap();
    assert_eq!(observed.claim(), &claim);
    assert_eq!(observed.expires_at(), AuthorityTime(3));
}

#[test]
fn every_admission_rule_has_a_distinct_refusal_and_precedence() {
    check_rules(&[]);
    for rule in RULES {
        check_rules(&[rule]);
    }
    for (index, first) in RULES.iter().enumerate() {
        for second in &RULES[index + 1..] {
            check_rules(&[*second, *first]);
        }
    }
}

proptest! {
    #[test]
    fn mixed_ineligible_candidates_match_the_priority_table(
        rules in prop::collection::vec(prop::sample::select(RULES.as_slice()), 0..=20),
    ) {
        check_rules(&rules);
    }
}

#[test]
fn static_assignment_and_read_replicas_keep_a_single_writer() {
    let scope = scope();
    let first = holder("assigned", "first-session");
    let second = holder("assigned", "second-session");
    let required = actor("required");
    let excluded = actor("excluded");
    let mut admission = Admission::new(5);
    admission.family.replication = ReplicationMode::ReadReplicas;
    admission.family.resources = Resources {
        cpu_millis: 4,
        memory_bytes: 1_024,
    };
    // A peer's co-location requirements apply to its own admission.
    let mut present = Affinity::default();
    present.with.insert(scope.actor.clone());
    admission.occupants.insert(required.clone(), present);
    let mut policy = admission.policy();
    policy.mode = PlacementMode::Static {
        node: first.node.clone(),
    };
    policy.affinity.with.insert(required);
    policy.affinity.apart.insert(excluded);
    let candidacy = |who| {
        let mut candidate = admission.candidate(who);
        candidate.durability = Durability::Durable;
        candidate.available = Resources {
            cpu_millis: 5,
            memory_bytes: 1_025,
        };
        Candidacy {
            policy: &policy,
            candidate,
        }
    };
    let row = view(&scope, &Ownership::Unassigned, 0)
        .decide(PlacementRequest::Acquire(candidacy(&first)))
        .unwrap();
    let authority = view(&scope, &row, 1);
    let grant = authority.grant().unwrap();
    let blocked = authority.decide(PlacementRequest::Acquire(candidacy(&second)));
    assert_eq!(
        blocked,
        Err(PlacementRefusal::Held {
            epoch: epoch(1),
            expires_at: AuthorityTime(5)
        })
    );
    let replacement = authority
        .decide(PlacementRequest::Supersede {
            expected: grant.claim(),
            replacement: candidacy(&second),
        })
        .unwrap();
    let current = view(&scope, &replacement, 1);
    let live = current.grant().unwrap();
    assert_eq!(
        live.claim(),
        &PlacementClaim {
            scope: scope.clone(),
            holder: second,
            epoch: epoch(2)
        }
    );
    assert_eq!(live.expires_at(), AuthorityTime(6));
    let stale = current.check(grant.claim()).unwrap_err();
    let mismatch = epoch(1).check(Some(epoch(2))).unwrap_err();
    assert_eq!(stale, FenceRefusal::Epoch(mismatch));
}

#[test]
fn durable_candidate_has_enough_capacity_at_or_above_each_requirement() {
    let scope = scope();
    let candidate = holder("node", "session");
    let mut admission = Admission::new(5);
    admission.family.durability = Durability::Durable;
    admission.family.resources = Resources {
        cpu_millis: 4,
        memory_bytes: 1_024,
    };
    let policy = admission.policy();
    let next = Ownership::Held(Lease::from_stored(candidate.clone(), epoch(1), positive(5)));
    for cpu_millis in [3, 4, 5] {
        for memory_bytes in [1_023, 1_024, 1_025] {
            let mut input = admission.candidate(&candidate);
            input.durability = Durability::Durable;
            input.available = Resources {
                cpu_millis,
                memory_bytes,
            };
            let actual = view(&scope, &Ownership::Unassigned, 0).decide(PlacementRequest::Acquire(
                Candidacy {
                    policy: &policy,
                    candidate: input,
                },
            ));
            match (cpu_millis, memory_bytes) {
                (3, _) => assert_eq!(
                    actual,
                    Err(PlacementRefusal::Ineligible(EligibilityRefusal::Cpu))
                ),
                (_, 1_023) => assert_eq!(
                    actual,
                    Err(PlacementRefusal::Ineligible(EligibilityRefusal::Memory))
                ),
                _ => assert_eq!(actual.unwrap(), next),
            }
        }
    }
}
