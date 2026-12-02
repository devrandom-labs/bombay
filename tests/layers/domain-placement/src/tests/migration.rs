use proptest::prelude::*;

use crate::domain::auth::AuthorityTime;
use crate::domain::durable::StreamVersion;
use crate::placement::{
    AuthorityView, Candidacy, CutoverRefusal, CutoverView, Durability, EligibilityRefusal,
    FenceRefusal, Lease, MigrationAttempt, MigrationCutover, MigrationGateRefusal, MigrationId,
    MigrationImage, MigrationRecovery, MigrationStartRefusal, Ownership, PlacementClaim,
    PlacementMode, PlacementRefusal, PlacementRequest, Quiescence, QuiescenceProgress,
    QuiescenceRefusal, SourceGate,
};

use super::{Admission, actor, epoch, holder, positive, scope, view};

mod schedule;

struct Migration {
    attempt: MigrationAttempt,
    row: Ownership,
    admission: Admission,
}

impl Migration {
    fn new(generation: u64, deadline: u64) -> Self {
        let source = PlacementClaim {
            scope: scope(),
            holder: holder("node", "source"),
            epoch: epoch(generation),
        };
        let row = Ownership::Held(Lease::from_stored(
            source.holder.clone(),
            source.epoch,
            positive(deadline),
        ));
        let attempt = MigrationAttempt {
            id: MigrationId::new(positive(2)),
            source,
            target: holder("node", "target"),
        };
        Self {
            attempt,
            row,
            admission: Admission::new(30),
        }
    }

    fn authority(&self, now: u64) -> AuthorityView<'_> {
        view(&self.attempt.source.scope, &self.row, now)
    }

    fn cutover_view(&self, now: u64) -> CutoverView<'_> {
        CutoverView {
            authority: self.authority(now),
            gate: SourceGate::Frozen(&self.attempt),
        }
    }
}

fn report(attempt: &MigrationAttempt, image: MigrationImage) -> Quiescence<'_> {
    Quiescence {
        attempt,
        gate: SourceGate::Frozen(attempt),
        commands: QuiescenceProgress::Settled,
        observations: QuiescenceProgress::Settled,
        image,
    }
}

#[test]
fn begin_requires_live_source_before_checking_the_distinct_target() {
    let mut migration = Migration::new(3, 20);
    migration.attempt.target = migration.attempt.source.holder.clone();
    let live = MigrationCutover::begin(&migration.attempt, &migration.authority(19));
    assert_eq!(live.unwrap_err(), MigrationStartRefusal::SameHolder);
    let expired = MigrationCutover::begin(&migration.attempt, &migration.authority(20));
    assert_eq!(
        expired.unwrap_err(),
        MigrationStartRefusal::Fence(FenceRefusal::Expired {
            at: AuthorityTime(20),
        })
    );
    let unavailable = MigrationCutover::begin(&migration.attempt, &AuthorityView::Unavailable);
    assert_eq!(
        unavailable.unwrap_err(),
        MigrationStartRefusal::Fence(FenceRefusal::Unavailable)
    );
}

#[test]
fn an_earlier_freeze_cannot_quiesce_a_retry_for_the_same_source_and_target() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let earlier = MigrationAttempt {
        id: MigrationId::new(positive(1)),
        source: attempt.source.clone(),
        target: attempt.target.clone(),
    };
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();

    let stale_gate = Quiescence {
        gate: SourceGate::Frozen(&earlier),
        ..report(attempt, MigrationImage::VolatileRecoverable)
    };
    let refusal = cutover.quiesce(stale_gate);
    assert_eq!(
        refusal.unwrap_err(),
        QuiescenceRefusal::Gate(MigrationGateRefusal::WrongAttempt)
    );

    let stale_report = Quiescence {
        gate: SourceGate::Unavailable,
        ..report(&earlier, MigrationImage::Pending)
    };
    let refusal = cutover.quiesce(stale_report);
    assert_eq!(refusal.unwrap_err(), QuiescenceRefusal::WrongAttempt);
}

#[test]
fn quiescence_requires_a_closed_gate_then_each_settlement_in_order() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    for (gate, expected) in [
        (
            SourceGate::Open(&attempt.source),
            MigrationGateRefusal::Open,
        ),
        (SourceGate::Unavailable, MigrationGateRefusal::Unavailable),
    ] {
        let refused = cutover.quiesce(Quiescence {
            gate,
            commands: QuiescenceProgress::Pending,
            observations: QuiescenceProgress::Pending,
            ..report(attempt, MigrationImage::Pending)
        });
        assert_eq!(refused.unwrap_err(), QuiescenceRefusal::Gate(expected));
    }
    let commands = cutover.quiesce(Quiescence {
        commands: QuiescenceProgress::Pending,
        observations: QuiescenceProgress::Pending,
        ..report(attempt, MigrationImage::Pending)
    });
    let observations = cutover.quiesce(Quiescence {
        observations: QuiescenceProgress::Pending,
        ..report(attempt, MigrationImage::Pending)
    });
    let image = cutover.quiesce(report(attempt, MigrationImage::Pending));
    assert_eq!(commands.unwrap_err(), QuiescenceRefusal::CommandsPending);
    assert_eq!(
        observations.unwrap_err(),
        QuiescenceRefusal::ObservationsPending
    );
    assert_eq!(image.unwrap_err(), QuiescenceRefusal::StatePending);
}

#[test]
fn cutover_rechecks_the_gate_and_current_source_after_quiescence() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let retry = MigrationAttempt {
        id: MigrationId::new(positive(3)),
        source: attempt.source.clone(),
        target: attempt.target.clone(),
    };
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    let quiesced = cutover
        .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
        .unwrap();
    let policy = migration.admission.policy();
    let target = || migration.admission.candidacy(&policy, &attempt.target);
    let unavailable = quiesced.propose(
        &CutoverView {
            authority: AuthorityView::Unavailable,
            gate: SourceGate::Frozen(&retry),
        },
        target(),
    );
    assert_eq!(
        unavailable.unwrap_err(),
        CutoverRefusal::Placement(PlacementRefusal::Fence(FenceRefusal::Unavailable))
    );

    // The gate changes after a committed abort. A delayed proposal cannot undo it.
    for (gate, expected) in [
        (SourceGate::Unavailable, MigrationGateRefusal::Unavailable),
        (
            SourceGate::Open(&attempt.source),
            MigrationGateRefusal::Open,
        ),
        (
            SourceGate::Frozen(&retry),
            MigrationGateRefusal::WrongAttempt,
        ),
    ] {
        let refusal = quiesced.propose(
            &CutoverView {
                authority: migration.authority(19),
                gate,
            },
            target(),
        );
        assert_eq!(refusal.unwrap_err(), CutoverRefusal::Gate(expected));
        let unchanged = migration.authority(19).grant().unwrap();
        assert_eq!(unchanged.claim(), &attempt.source);
    }
    let wrong_target = holder("node", "wrong-target");
    let wrong_gate = quiesced.propose(
        &CutoverView {
            authority: migration.authority(20),
            gate: SourceGate::Frozen(&retry),
        },
        migration.admission.candidacy(&policy, &wrong_target),
    );
    assert_eq!(
        wrong_gate.unwrap_err(),
        CutoverRefusal::Gate(MigrationGateRefusal::WrongAttempt)
    );

    let expired = quiesced.propose(&migration.cutover_view(20), target());
    assert_eq!(
        expired.unwrap_err(),
        CutoverRefusal::Placement(PlacementRefusal::Fence(FenceRefusal::Expired {
            at: AuthorityTime(20),
        }))
    );
}

#[test]
fn wrong_target_precedes_wrong_image_and_placement_refusals() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    let durable = cutover
        .quiesce(report(
            attempt,
            MigrationImage::Durable {
                version: StreamVersion::new(12),
            },
        ))
        .unwrap();
    let quiesced = cutover
        .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
        .unwrap();
    let view = migration.cutover_view(20);
    let policy = migration.admission.policy();
    let wrong_target = holder("node", "another-session");
    let refused = durable.propose(&view, migration.admission.candidacy(&policy, &wrong_target));
    assert_eq!(refused.unwrap_err(), CutoverRefusal::WrongTarget);
    let refused = durable.propose(
        &view,
        migration.admission.candidacy(&policy, &attempt.target),
    );
    assert_eq!(refused.unwrap_err(), CutoverRefusal::WrongImageKind);

    let mut durable_admission = Admission::new(30);
    durable_admission.family.durability = Durability::Durable;
    let policy = durable_admission.policy();
    let refused = quiesced.propose(&view, durable_admission.candidacy(&policy, &attempt.target));
    assert_eq!(refused.unwrap_err(), CutoverRefusal::WrongImageKind);
}

#[test]
fn cutover_preserves_policy_and_borrowed_eligibility_refusals() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    let quiesced = cutover
        .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
        .unwrap();
    let mut policy = migration.admission.policy();
    policy.mode = PlacementMode::Static {
        node: holder("other-node", "other").node,
    };
    policy.affinity.with.insert(actor("required-peer"));
    let view = migration.cutover_view(10);
    let result = quiesced.propose(
        &view,
        migration.admission.candidacy(&policy, &attempt.target),
    );
    assert_eq!(
        result.unwrap_err(),
        CutoverRefusal::Placement(PlacementRefusal::Ineligible(EligibilityRefusal::WrongNode))
    );
    policy.mode = PlacementMode::Automatic;
    let result = quiesced.propose(
        &view,
        migration.admission.candidacy(&policy, &attempt.target),
    );
    let CutoverRefusal::Placement(PlacementRefusal::Ineligible(
        EligibilityRefusal::MissingAffinity(peer),
    )) = result.unwrap_err()
    else {
        panic!("expected the borrowed missing peer");
    };
    assert!(std::ptr::eq(peer, policy.affinity.with.first().unwrap()));
}

#[test]
fn cutover_preserves_epoch_and_expiry_exhaustion() {
    for (generation, deadline, now, refusal) in [
        (u64::MAX, 20, 1, PlacementRefusal::EpochExhausted),
        (3, u64::MAX, u64::MAX - 1, PlacementRefusal::ExpiryOverflow),
    ] {
        let migration = Migration::new(generation, deadline);
        let attempt = &migration.attempt;
        let cutover = MigrationCutover::begin(attempt, &migration.authority(now)).unwrap();
        let quiesced = cutover
            .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
            .unwrap();
        let policy = migration.admission.policy();
        let result = quiesced.propose(
            &migration.cutover_view(now),
            migration.admission.candidacy(&policy, &attempt.target),
        );
        assert_eq!(result.unwrap_err(), CutoverRefusal::Placement(refusal));
    }
}

proptest! {
    #[test]
    fn proposed_durable_handoff_binds_the_final_version_and_current_successor(
        generation in 1u64..=u64::MAX - 1,
        time in 2u64..200,
        version in any::<u64>(),
        attempt_id in 1u64..=u64::MAX,
    ) {
        let mut migration = Migration::new(generation, time + 1);
        migration.attempt.id = MigrationId::new(positive(attempt_id));
        migration.admission.family.durability = Durability::Durable;
        let attempt = &migration.attempt;
        let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
        let version = StreamVersion::new(version);
        let quiesced = cutover.quiesce(report(attempt, MigrationImage::Durable { version })).unwrap();
        let mut candidate = migration.admission.candidate(&attempt.target);
        candidate.durability = Durability::Durable;
        let policy = migration.admission.policy();

        let renewed = migration.authority(time).decide(PlacementRequest::Renew {
            claim: &attempt.source,
            term: positive(15),
        }).unwrap();
        let proposal = quiesced.propose(
            &CutoverView {
                authority: view(&attempt.source.scope, &renewed, time + 1),
                gate: SourceGate::Frozen(attempt),
            },
            Candidacy { policy: &policy, candidate },
        ).unwrap();
        prop_assert!(std::ptr::eq(proposal.attempt(), attempt));
        prop_assert_eq!(proposal.attempt().id.get(), positive(attempt_id));
        prop_assert_eq!(proposal.recovery(), MigrationRecovery::Durable { version });
        let old = view(&attempt.source.scope, &renewed, time + 1).grant().unwrap();
        prop_assert_eq!(old.claim(), &attempt.source);

        // Only serializing the whole proposal as a committed handoff changes the row.
        let committed = view(&attempt.source.scope, proposal.ownership(), time + 1);
        let grant = committed.grant().unwrap();
        prop_assert_eq!(&grant.claim().holder, &attempt.target);
        prop_assert_eq!(grant.claim().epoch, epoch(generation + 1));
        prop_assert_eq!(grant.expires_at(), AuthorityTime(time + 31));
        let prior = committed.check(&attempt.source);
        let Err(FenceRefusal::Epoch(mismatch)) = prior else {
            panic!("a committed cutover must fence the source: {prior:?}");
        };
        prop_assert_eq!(mismatch.current(), Some(grant.claim().epoch));
    }

    #[test]
    fn report_and_gate_each_require_the_exact_source_and_target(generation in 1u64..1000) {
        let migration = Migration::new(generation, 20);
        let attempt = &migration.attempt;
        let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
        let stale = [
            MigrationAttempt {
                id: attempt.id,
                source: PlacementClaim { epoch: epoch(generation + 1), ..attempt.source.clone() },
                target: attempt.target.clone(),
            },
            MigrationAttempt {
                id: attempt.id,
                source: attempt.source.clone(),
                target: holder("node", "retry-target"),
            },
        ];
        for prior in &stale {
            let wrong_report = cutover.quiesce(Quiescence {
                gate: SourceGate::Frozen(attempt),
                ..report(prior, MigrationImage::VolatileRecoverable)
            });
            prop_assert_eq!(wrong_report.unwrap_err(), QuiescenceRefusal::WrongAttempt);
            let wrong_gate = cutover.quiesce(Quiescence {
                gate: SourceGate::Frozen(prior),
                ..report(attempt, MigrationImage::VolatileRecoverable)
            });
            prop_assert_eq!(
                wrong_gate.unwrap_err(),
                QuiescenceRefusal::Gate(MigrationGateRefusal::WrongAttempt)
            );
        }
    }
}
