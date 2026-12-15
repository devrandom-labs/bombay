use std::cmp::Ordering;

use proptest::prelude::*;
use proptest::strategy::Union;

use crate::domain::auth::AuthorityTime;
use crate::placement::{
    AcquireIntent, AuthorityView, BoundPrior, FenceRefusal, Holder, Lease, Ownership,
    PlacementClaim, PlacementScope, PriorIdentity, PriorRefusal, VolatileLossPolicy, VolatilePrior,
    VolatileRecovery, VolatileRefusal, VolatileState,
};

use super::super::{actor, epoch, holder, positive, scope, view};
use super::VOLATILE_POLICIES;

#[derive(Clone, Copy, Debug)]
enum Side {
    Local,
    Foreign,
}

#[derive(Clone, Copy, Debug)]
enum PriorKind {
    Fresh { last: Option<u64> },
    Failover { last: u64 },
}

impl PriorKind {
    const fn last(self) -> Option<u64> {
        match self {
            Self::Fresh { last } => last,
            Self::Failover { last } => Some(last),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Liveness {
    Live,
    Lapsed,
}

#[derive(Clone, Copy, Debug)]
struct LeaseClock {
    expires_at: u64,
    now: u64,
    liveness: Liveness,
}

#[derive(Clone, Copy, Debug)]
enum RowCase {
    Unassigned,
    Vacant(u64),
    Lease {
        generation: u64,
        side: Side,
        clock: LeaseClock,
    },
}

#[derive(Clone, Copy, Debug)]
enum ReadCase {
    Current,
    Unavailable,
    OtherScope,
}

#[derive(Clone, Copy, Debug)]
enum IntentCase {
    Acquire,
    SupersedeExact,
    SupersedeOtherEpoch,
    SupersedeOtherHolder,
    SupersedeOtherScope,
}

#[derive(Debug, Eq, PartialEq)]
struct Accepted {
    policy: VolatileLossPolicy,
    prior: VolatileState,
    replacement: PlacementClaim,
}

fn side_holder(side: Side) -> Holder {
    match side {
        Side::Local => holder("node", "local"),
        Side::Foreign => holder("other-node", "foreign"),
    }
}

fn other_scope() -> PlacementScope {
    PlacementScope {
        actor: actor("reader"),
        ..scope()
    }
}

fn claim_at(scope: PlacementScope, holder: Holder, generation: u64) -> PlacementClaim {
    PlacementClaim {
        scope,
        holder,
        epoch: epoch(generation),
    }
}

fn lease_row(claim: &PlacementClaim, expires_at: u64) -> Ownership {
    Ownership::Held(Lease::from_stored(
        claim.holder.clone(),
        claim.epoch,
        positive(expires_at),
    ))
}

fn accepted(
    result: Result<VolatileRecovery<'_>, VolatileRefusal>,
) -> Result<Accepted, VolatileRefusal> {
    result.map(|recovery| Accepted {
        policy: recovery.policy(),
        prior: recovery.prior(),
        replacement: recovery.replacement().clone(),
    })
}

fn generation() -> impl Strategy<Value = u64> {
    prop_oneof![
        Just(1_u64),
        Just(2_u64),
        Just(u64::MAX - 1),
        Just(u64::MAX),
        1..=u64::MAX,
    ]
}

/// `now == expires_at` is the first lapsed instant and `expires_at - 1` the last live one.
fn lease_clock() -> impl Strategy<Value = LeaseClock> {
    prop_oneof![Just(1_u64), Just(2_u64), Just(u64::MAX), 1..=u64::MAX].prop_flat_map(
        |expires_at| {
            let live =
                prop_oneof![Just(expires_at - 1), 0..expires_at].prop_map(move |now| LeaseClock {
                    expires_at,
                    now,
                    liveness: Liveness::Live,
                });
            let lapsed =
                prop_oneof![Just(expires_at), expires_at..=u64::MAX].prop_map(move |now| {
                    LeaseClock {
                        expires_at,
                        now,
                        liveness: Liveness::Lapsed,
                    }
                });
            prop_oneof![live, lapsed]
        },
    )
}

fn row_case() -> impl Strategy<Value = RowCase> {
    prop_oneof![
        Just(RowCase::Unassigned),
        generation().prop_map(RowCase::Vacant),
        (
            generation(),
            prop_oneof![Just(Side::Local), Just(Side::Foreign)],
            lease_clock()
        )
            .prop_map(|(generation, side, clock)| RowCase::Lease {
                generation,
                side,
                clock
            }),
    ]
}

/// Granted epochs around the predicted successor, including the skip `successor + 1`.
fn granted_near(last: Option<u64>) -> impl Strategy<Value = u64> {
    let successor = last.map_or(Some(1), |issued| issued.checked_add(1));
    let mut options = vec![
        Just(1_u64).boxed(),
        Just(u64::MAX).boxed(),
        (1..=u64::MAX).boxed(),
    ];
    if let Some(next) = successor {
        options.push(Just(next).boxed());
        options.push(Just(next).boxed());
        if let Some(skip) = next.checked_add(1) {
            options.push(Just(skip).boxed());
        }
    }
    if let Some(issued) = last {
        options.push(Just(issued).boxed());
    }
    Union::new(options)
}

struct Classified {
    row: Ownership,
    now: u64,
}

fn materialize(case: RowCase) -> Classified {
    match case {
        RowCase::Unassigned => Classified {
            row: Ownership::Unassigned,
            now: 7,
        },
        RowCase::Vacant(generation) => Classified {
            row: Ownership::Vacant(epoch(generation)),
            now: 7,
        },
        RowCase::Lease {
            generation,
            side,
            clock,
        } => {
            let lease = claim_at(scope(), side_holder(side), generation);
            Classified {
                row: lease_row(&lease, clock.expires_at),
                now: clock.now,
            }
        }
    }
}

fn supersede_target(case: RowCase, intent: IntentCase) -> Option<PlacementClaim> {
    let (generation, side) = match case {
        RowCase::Lease {
            generation, side, ..
        } => (generation, side),
        RowCase::Vacant(generation) => (generation, Side::Foreign),
        RowCase::Unassigned => (1, Side::Foreign),
    };
    match intent {
        IntentCase::Acquire => None,
        IntentCase::SupersedeExact => Some(claim_at(scope(), side_holder(side), generation)),
        IntentCase::SupersedeOtherEpoch => Some(claim_at(
            scope(),
            side_holder(side),
            if generation == 1 { 2 } else { generation - 1 },
        )),
        IntentCase::SupersedeOtherHolder => Some(claim_at(
            scope(),
            holder("wrong-node", "intruder"),
            generation,
        )),
        IntentCase::SupersedeOtherScope => {
            Some(claim_at(other_scope(), side_holder(side), generation))
        }
    }
}

/// The `classify` row table from the #485 design, keyed by the generated case.
fn expected_classification(
    case: RowCase,
    read: ReadCase,
    intent: IntentCase,
) -> Result<VolatilePrior, PriorRefusal> {
    match (read, intent) {
        (ReadCase::Unavailable, _) => return Err(PriorRefusal::Unavailable),
        (ReadCase::OtherScope, _) | (ReadCase::Current, IntentCase::SupersedeOtherScope) => {
            return Err(PriorRefusal::WrongScope);
        }
        (ReadCase::Current, _) => {}
    }
    match case {
        RowCase::Unassigned => Ok(VolatilePrior::Fresh { last_issued: None }),
        RowCase::Vacant(generation) => Ok(VolatilePrior::Fresh {
            last_issued: Some(epoch(generation)),
        }),
        RowCase::Lease {
            generation,
            side,
            clock,
        } => {
            let lease = claim_at(scope(), side_holder(side), generation);
            match (intent, clock.liveness) {
                (IntentCase::SupersedeExact, _) | (_, Liveness::Lapsed) => {
                    Ok(VolatilePrior::Failover { prior: lease })
                }
                (_, Liveness::Live) => Err(PriorRefusal::Occupied {
                    lease: Box::new(lease),
                    expires_at: AuthorityTime(clock.expires_at),
                }),
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum ReplacementRow {
    Live,
    Lapsed,
    Vacant,
    Unavailable,
}

fn replacement_row() -> impl Strategy<Value = ReplacementRow> {
    prop_oneof![
        3 => Just(ReplacementRow::Live),
        1 => Just(ReplacementRow::Lapsed),
        1 => Just(ReplacementRow::Vacant),
        1 => Just(ReplacementRow::Unavailable),
    ]
}

const REPLACEMENT_EXPIRY: u64 = 50;

fn replacement_view_row(replacement: &PlacementClaim, row: ReplacementRow) -> Ownership {
    match row {
        ReplacementRow::Live | ReplacementRow::Lapsed | ReplacementRow::Unavailable => {
            lease_row(replacement, REPLACEMENT_EXPIRY)
        }
        ReplacementRow::Vacant => Ownership::Vacant(replacement.epoch),
    }
}

fn replacement_view<'row>(
    replacement: &'row PlacementClaim,
    ownership: &'row Ownership,
    row: ReplacementRow,
) -> AuthorityView<'row> {
    match row {
        ReplacementRow::Live | ReplacementRow::Vacant => {
            view(&replacement.scope, ownership, REPLACEMENT_EXPIRY - 1)
        }
        ReplacementRow::Lapsed => view(&replacement.scope, ownership, REPLACEMENT_EXPIRY),
        ReplacementRow::Unavailable => AuthorityView::Unavailable,
    }
}

fn expected_fence(replacement: &PlacementClaim, row: ReplacementRow) -> Result<(), FenceRefusal> {
    match row {
        ReplacementRow::Live => Ok(()),
        ReplacementRow::Lapsed => Err(FenceRefusal::Expired {
            at: AuthorityTime(REPLACEMENT_EXPIRY),
        }),
        ReplacementRow::Vacant => Err(FenceRefusal::Vacant {
            last_issued: Some(replacement.epoch),
        }),
        ReplacementRow::Unavailable => Err(FenceRefusal::Unavailable),
    }
}

fn abandoned(
    policy: VolatileLossPolicy,
    replacement: &PlacementClaim,
    row: ReplacementRow,
) -> Result<Accepted, VolatileRefusal> {
    expected_fence(replacement, row)
        .map_err(VolatileRefusal::ReplacementFence)
        .map(|()| Accepted {
            policy,
            prior: VolatileState::Abandoned,
            replacement: replacement.clone(),
        })
}

fn unidentified_pair() -> impl Strategy<Value = (Option<u64>, u64)> {
    prop_oneof![Just(None), generation().prop_map(Some)].prop_flat_map(|expected| {
        let mut granted = vec![
            Just(1_u64).boxed(),
            Just(u64::MAX).boxed(),
            (1..=u64::MAX).boxed(),
        ];
        if let Some(predicted) = expected {
            granted.push(Just(predicted).boxed());
            if let Some(below) = predicted.checked_sub(1).filter(|below| *below > 0) {
                granted.push(Just(below).boxed());
            }
            if let Some(above) = predicted.checked_add(1) {
                granted.push(Just(above).boxed());
                granted.push(Just(above).boxed());
            }
        }
        (Just(expected), Union::new(granted))
    })
}

proptest! {
    #[test]
    fn prop_volatile_prior_classify(
        case in row_case(),
        read in prop_oneof![
            4 => Just(ReadCase::Current),
            1 => Just(ReadCase::Unavailable),
            1 => Just(ReadCase::OtherScope),
        ],
        intent in prop_oneof![
            Just(IntentCase::Acquire),
            Just(IntentCase::SupersedeExact),
            Just(IntentCase::SupersedeOtherEpoch),
            Just(IntentCase::SupersedeOtherHolder),
            Just(IntentCase::SupersedeOtherScope),
        ],
    ) {
        let read_scope = scope();
        let row_scope = match read {
            ReadCase::OtherScope => other_scope(),
            ReadCase::Current | ReadCase::Unavailable => scope(),
        };
        let Classified { row, now } = materialize(case);
        let authority = match read {
            ReadCase::Unavailable => AuthorityView::Unavailable,
            ReadCase::Current | ReadCase::OtherScope => view(&row_scope, &row, now),
        };
        let target = supersede_target(case, intent);
        let acquire = target.as_ref().map_or(AcquireIntent::Acquire, AcquireIntent::Supersede);

        let classified = VolatilePrior::classify(&authority, &read_scope, acquire);

        prop_assert_eq!(classified, expected_classification(case, read, intent));
    }

    #[test]
    fn prop_volatile_prior_bind(
        (kind, granted) in prop_oneof![
            Just(PriorKind::Fresh { last: None }),
            generation().prop_map(|last| PriorKind::Fresh { last: Some(last) }),
            generation().prop_map(|last| PriorKind::Failover { last }),
        ]
        .prop_flat_map(|kind| (Just(kind), granted_near(kind.last()))),
        side in prop_oneof![Just(Side::Local), Just(Side::Foreign)],
    ) {
        let replacement = claim_at(scope(), holder("node", "replacement"), granted);
        let (classified, known) = match kind {
            PriorKind::Failover { last } => {
                let prior = claim_at(scope(), side_holder(side), last);
                (VolatilePrior::Failover { prior: prior.clone() }, Some(prior))
            }
            PriorKind::Fresh { last } => (VolatilePrior::Fresh { last_issued: last.map(epoch) }, None),
        };
        let predicted = kind.last().map_or(Some(1), |issued| issued.checked_add(1));

        let bound = classified.bind(&replacement);

        let expected = match (predicted == Some(granted), known) {
            (true, None) => BoundPrior::Fresh,
            (true, Some(prior)) => BoundPrior::Failover(PriorIdentity::Known(prior)),
            (false, _) => BoundPrior::Failover(PriorIdentity::Unidentified {
                expected: predicted.map(epoch),
                granted: epoch(granted),
            }),
        };
        prop_assert_eq!(bound, expected);
    }

    #[test]
    fn prop_decide_prior_foreign_prior_follows_the_peer_health_rules(
        policy in prop::sample::select(VOLATILE_POLICIES.to_vec()),
        prior_generation in generation(),
        replacement_generation in generation(),
        row in replacement_row(),
        prior_scope in prop_oneof![3 => Just(scope()), 1 => Just(other_scope())],
    ) {
        let prior = claim_at(prior_scope.clone(), side_holder(Side::Foreign), prior_generation);
        let replacement = claim_at(scope(), side_holder(Side::Local), replacement_generation);
        let ownership = replacement_view_row(&replacement, row);
        let authority = replacement_view(&replacement, &ownership, row);

        let decided = accepted(policy.decide_prior(
            &PriorIdentity::Known(prior.clone()),
            &replacement,
            &authority,
        ));

        let expected = match (prior_scope == scope(), row, replacement_generation.cmp(&prior_generation)) {
            (false, _, _) => Err(VolatileRefusal::WrongScope),
            (true, ReplacementRow::Unavailable, _) => Err(VolatileRefusal::PriorLeaseUnresolved),
            (true, _, Ordering::Less)
            | (true, ReplacementRow::Live | ReplacementRow::Lapsed, Ordering::Equal) => {
                Err(VolatileRefusal::AuthorityConflict)
            }
            (true, ReplacementRow::Vacant, Ordering::Equal)
            | (true, ReplacementRow::Lapsed | ReplacementRow::Vacant, Ordering::Greater) => {
                Err(VolatileRefusal::ReplacementEpoch)
            }
            (true, ReplacementRow::Live, Ordering::Greater) => abandoned(policy, &replacement, row),
        };
        prop_assert_eq!(decided, expected);
    }

    #[test]
    fn prop_decide_prior_same_holder_checks_scope_fence_and_epoch(
        policy in prop::sample::select(VOLATILE_POLICIES.to_vec()),
        prior_generation in generation(),
        replacement_generation in generation(),
        row in replacement_row(),
        prior_scope in prop_oneof![3 => Just(scope()), 1 => Just(other_scope())],
    ) {
        let prior = claim_at(prior_scope.clone(), side_holder(Side::Local), prior_generation);
        let replacement = claim_at(scope(), side_holder(Side::Local), replacement_generation);
        let ownership = replacement_view_row(&replacement, row);
        let authority = replacement_view(&replacement, &ownership, row);

        let decided = accepted(policy.decide_prior(
            &PriorIdentity::Known(prior),
            &replacement,
            &authority,
        ));

        let expected = if prior_scope == scope() {
            abandoned(policy, &replacement, row).and_then(|accepted| {
                if replacement_generation > prior_generation {
                    Ok(accepted)
                } else {
                    Err(VolatileRefusal::ReplacementEpoch)
                }
            })
        } else {
            Err(VolatileRefusal::WrongScope)
        };
        prop_assert_eq!(decided, expected);
    }

    #[test]
    fn prop_decide_prior_unidentified_requires_the_granted_skip(
        policy in prop::sample::select(VOLATILE_POLICIES.to_vec()),
        (expected, granted) in unidentified_pair(),
        replacement_generation in prop_oneof![3 => Just(None), 1 => generation().prop_map(Some)],
        row in replacement_row(),
    ) {
        let replacement_generation = replacement_generation.unwrap_or(granted);
        let replacement = claim_at(scope(), side_holder(Side::Local), replacement_generation);
        let ownership = replacement_view_row(&replacement, row);
        let authority = replacement_view(&replacement, &ownership, row);
        let prior = PriorIdentity::Unidentified {
            expected: expected.map(epoch),
            granted: epoch(granted),
        };

        let decided = accepted(policy.decide_prior(&prior, &replacement, &authority));

        let skipped = replacement_generation == granted
            && expected.is_some_and(|predicted| granted > predicted);
        let wanted = if skipped {
            abandoned(policy, &replacement, row)
        } else {
            Err(VolatileRefusal::ReplacementEpoch)
        };
        prop_assert_eq!(decided, wanted);
    }
}

#[test]
fn a_lapsed_local_lease_is_failover_and_a_live_one_is_occupied() {
    let local = claim_at(scope(), side_holder(Side::Local), 4);
    let row = lease_row(&local, 20);

    assert_eq!(
        VolatilePrior::classify(
            &view(&local.scope, &row, 20),
            &scope(),
            AcquireIntent::Acquire
        ),
        Ok(VolatilePrior::Failover {
            prior: local.clone()
        })
    );
    assert_eq!(
        VolatilePrior::classify(
            &view(&local.scope, &row, 19),
            &scope(),
            AcquireIntent::Acquire
        ),
        Err(PriorRefusal::Occupied {
            lease: Box::new(local),
            expires_at: AuthorityTime(20),
        })
    );
}

#[test]
fn an_exhausted_prior_epoch_binds_unidentified_with_no_successor() {
    let prior = claim_at(scope(), side_holder(Side::Foreign), u64::MAX);
    let replacement = claim_at(scope(), side_holder(Side::Local), u64::MAX);

    assert_eq!(
        VolatilePrior::Failover { prior }.bind(&replacement),
        BoundPrior::Failover(PriorIdentity::Unidentified {
            expected: None,
            granted: epoch(u64::MAX),
        })
    );
    assert_eq!(
        VolatilePrior::Fresh {
            last_issued: Some(epoch(u64::MAX))
        }
        .bind(&replacement),
        BoundPrior::Failover(PriorIdentity::Unidentified {
            expected: None,
            granted: epoch(u64::MAX),
        })
    );
}

#[test]
fn a_vacant_row_binds_fresh_only_at_its_exact_successor() {
    let prior = VolatilePrior::Fresh {
        last_issued: Some(epoch(4)),
    };
    let successor = claim_at(scope(), side_holder(Side::Local), 5);
    let skipped = claim_at(scope(), side_holder(Side::Local), 6);

    assert_eq!(prior.clone().bind(&successor), BoundPrior::Fresh);
    assert_eq!(
        prior.bind(&skipped),
        BoundPrior::Failover(PriorIdentity::Unidentified {
            expected: Some(epoch(5)),
            granted: epoch(6),
        })
    );
}
