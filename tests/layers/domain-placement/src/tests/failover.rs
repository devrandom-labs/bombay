use proptest::prelude::*;

use crate::domain::auth::{AuthorityTime, DeploymentId, TenantId};
use crate::placement::{
    AdmissionRefusal, AuthorityView, FenceRefusal, Lease, LeaseLossRestriction, MigrationAttempt,
    MigrationId, Ownership, OwnershipLoss, PeerContact, PeerFollowUp, PeerHealth, PeerHealthState,
    PeerObservation, PeerObservationResult, PeerOwnershipObservation, PeerReport,
    PeerReportRefusal, PlacementClaim, PlacementScope, RetirementEvidence, SourceGate,
    VolatileDecision, VolatileLossEvidence, VolatileLossPolicy, VolatileRefusal, VolatileState,
};

use super::{actor, epoch, holder, positive, scope, view};

mod prior;

const VOLATILE_POLICIES: [VolatileLossPolicy; 3] = [
    VolatileLossPolicy::Reinitialize,
    VolatileLossPolicy::ApplicationRecovery,
    VolatileLossPolicy::Unrecoverable,
];

fn claim(generation: u64, session: &str) -> PlacementClaim {
    PlacementClaim {
        scope: scope(),
        holder: holder("node", session),
        epoch: epoch(generation),
    }
}

fn held(claim: &PlacementClaim, deadline: u64) -> Ownership {
    Ownership::Held(Lease::from_stored(
        claim.holder.clone(),
        claim.epoch,
        positive(deadline),
    ))
}

#[test]
fn skipped_expiry_and_late_live_view_preserve_supersession_and_the_raw_fence() {
    let source = claim(3, "source");
    let replacement = claim(4, "replacement");
    let live = held(&source, 20);
    let newer = held(&replacement, 90);
    let watch = PeerHealth::new(source.clone());
    let observed =
        watch.observe_ownership(&view(&source.scope, &newer, 30), SourceGate::Open(&source));
    assert_eq!(
        observed.health.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(4) })
    );
    assert_eq!(
        observed.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::LeaseEnded,
            authority: view(&source.scope, &newer, 30).check(&source),
        }
    );

    let old_deadline = held(&source, 50);
    let late = observed.health.observe_ownership(
        &view(&source.scope, &old_deadline, 31),
        SourceGate::Open(&source),
    );
    assert_eq!(
        late.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::AuthorityRegression,
            authority: Ok(()),
        }
    );
    assert_eq!(
        late.health.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(4) })
    );
    assert_eq!(late.health.follow_up(), PeerFollowUp::ReconcileAuthority);
    assert_eq!(
        view(&source.scope, &live, 20).check(&source),
        Err(FenceRefusal::Expired {
            at: AuthorityTime(20)
        })
    );
}

fn observe_row(
    watch: PeerHealth,
    source: &PlacementClaim,
    row: &Ownership,
    now: u64,
) -> PeerOwnershipObservation {
    watch.observe_ownership(&view(&source.scope, row, now), SourceGate::Open(source))
}

fn peer_report(
    watch: PeerHealth,
    source: &PlacementClaim,
    observation: PeerObservation,
) -> PeerObservationResult {
    watch.observe(PeerReport {
        deployment: &source.scope.deployment,
        holder: &source.holder,
        observation,
    })
}

fn report_contact(watch: PeerHealth, source: &PlacementClaim, contact: PeerContact) -> PeerHealth {
    let report = peer_report(watch, source, PeerObservation::Contact(contact));
    assert_eq!(report.result, Ok(()));
    report.health
}

fn blocked(reason: AdmissionRefusal, authority: Result<(), FenceRefusal>) -> LeaseLossRestriction {
    LeaseLossRestriction::Blocked { reason, authority }
}

#[test]
fn rejects_other_deployments_sessions_and_incomplete_joins() {
    let source = claim(3, "source");
    let row = held(&source, 100);
    let watch = PeerHealth::new(source.clone());
    assert_eq!(watch.contact(), PeerContact::Suspected);
    assert_eq!(
        watch.state(),
        PeerHealthState::Contact(PeerContact::Suspected)
    );
    assert_eq!(watch.follow_up(), PeerFollowUp::ProbeAndCheckAuthority);

    let wrong_session = claim(3, "different-session");
    let wrong_deployment = PlacementClaim {
        scope: PlacementScope {
            deployment: DeploymentId::try_from(Box::from("other-deploy")).unwrap(),
            ..source.scope.clone()
        },
        ..source.clone()
    };
    for (reporting, evidence, refusal) in [
        (
            &wrong_session,
            RetirementEvidence::Joined,
            PeerReportRefusal::WrongHolder,
        ),
        (
            &wrong_deployment,
            RetirementEvidence::Joined,
            PeerReportRefusal::WrongDeployment,
        ),
        (
            &source,
            RetirementEvidence::Incomplete,
            PeerReportRefusal::IncompleteRetirement,
        ),
    ] {
        let watch = PeerHealth::new(source.clone());
        let rejected = peer_report(watch, reporting, PeerObservation::Retirement(evidence));
        assert_eq!(rejected.result, Err(refusal));
        assert_eq!(
            rejected.health.state(),
            PeerHealthState::Contact(PeerContact::Suspected)
        );
        let live = observe_row(rejected.health, &source, &row, 5);
        assert_eq!(live.restriction, LeaseLossRestriction::Admit);
    }
}

#[test]
fn both_open_and_frozen_gates_require_the_exact_holder_at_the_current_epoch() {
    let source = claim(3, "source");
    let other_session = claim(3, "different-session");
    let wrong_freeze = MigrationAttempt {
        id: MigrationId::new(positive(5)),
        source: other_session.clone(),
        target: holder("target", "session"),
    };
    let row = held(&source, 30);
    let current = view(&source.scope, &row, 10);
    let mut watch = PeerHealth::new(source.clone());

    for gate in [
        SourceGate::Open(&other_session),
        SourceGate::Frozen(&wrong_freeze),
    ] {
        let observed = watch.observe_ownership(&current, gate);
        assert_eq!(
            observed.restriction,
            blocked(AdmissionRefusal::WrongGate, Ok(()))
        );
        watch = observed.health;
    }
}

#[test]
fn foreign_deployment_and_tenant_cannot_advance_the_watch() {
    let source = claim(3, "source");
    let same_slot = held(&source, 30);
    let foreign_slot = Ownership::Vacant(epoch(90));
    let scopes = [
        PlacementScope {
            deployment: DeploymentId::try_from(Box::from("other-deploy")).unwrap(),
            ..source.scope.clone()
        },
        PlacementScope {
            tenant: TenantId::try_from(Box::from("other-tenant")).unwrap(),
            ..source.scope.clone()
        },
    ];
    let mut watch = observe_row(PeerHealth::new(source.clone()), &source, &same_slot, 9).health;
    for scope in &scopes {
        let other = view(scope, &foreign_slot, 100);
        let observed = watch.observe_ownership(&other, SourceGate::Open(&source));
        assert_eq!(
            observed.restriction,
            blocked(AdmissionRefusal::Authority, Err(FenceRefusal::WrongScope))
        );
        assert_eq!(observed.health.loss(), None);
        assert_eq!(
            observed.health.follow_up(),
            PeerFollowUp::ProbeAndCheckAuthority
        );
        let same = observe_row(observed.health, &source, &same_slot, 10);
        assert_eq!(same.restriction, LeaseLossRestriction::Admit);
        watch = same.health;
    }
}

#[test]
fn retirement_remains_visible_alongside_contact_and_lease_loss() {
    let source = claim(3, "source");
    let row = held(&source, 100);
    for retire_at in [99, 100] {
        let before = observe_row(PeerHealth::new(source.clone()), &source, &row, retire_at);
        let joined = peer_report(
            before.health,
            &source,
            PeerObservation::Retirement(RetirementEvidence::Joined),
        );
        assert_eq!(joined.result, Ok(()));
        let incomplete = peer_report(
            joined.health,
            &source,
            PeerObservation::Retirement(RetirementEvidence::Incomplete),
        );
        assert_eq!(
            incomplete.result,
            Err(PeerReportRefusal::IncompleteRetirement)
        );
        let watch = report_contact(incomplete.health, &source, PeerContact::Unreachable);
        assert_eq!(watch.contact(), PeerContact::Unreachable);
        assert_eq!(watch.state(), PeerHealthState::ConfirmedRetired);
        assert_eq!(
            watch.follow_up(),
            PeerFollowUp::RetainRetirementAndCheckAuthority
        );
        let observed = observe_row(watch, &source, &row, retire_at);
        if retire_at == 99 {
            assert_eq!(
                observed.restriction,
                blocked(AdmissionRefusal::Retired, Ok(()))
            );
            assert_eq!(observed.health.loss(), None);
        } else {
            let loss = OwnershipLoss::LeaseExpired {
                at: AuthorityTime(100),
            };
            assert_eq!(
                observed.restriction,
                blocked(
                    AdmissionRefusal::LeaseEnded,
                    Err(FenceRefusal::Expired {
                        at: AuthorityTime(100)
                    })
                )
            );
            assert_eq!(observed.health.loss(), Some(loss));
        }
    }
}

#[test]
fn retirement_takes_priority_over_an_outage_but_yields_to_authority_conflict() {
    let source = claim(3, "source");
    let joined = peer_report(
        PeerHealth::new(source.clone()),
        &source,
        PeerObservation::Retirement(RetirementEvidence::Joined),
    );
    assert_eq!(joined.result, Ok(()));
    let unavailable = joined
        .health
        .observe_ownership(&AuthorityView::Unavailable, SourceGate::Open(&source));
    assert_eq!(
        unavailable.restriction,
        blocked(AdmissionRefusal::Retired, Err(FenceRefusal::Unavailable))
    );
    let unassigned = observe_row(unavailable.health, &source, &Ownership::Unassigned, 2);
    assert_eq!(
        unassigned.restriction,
        blocked(
            AdmissionRefusal::AuthorityRegression,
            Err(FenceRefusal::Vacant { last_issued: None })
        )
    );
    assert_eq!(
        unassigned.health.follow_up(),
        PeerFollowUp::ReconcileAuthority
    );
    assert_eq!(unassigned.health.state(), PeerHealthState::ConfirmedRetired);
}

#[test]
fn admission_checks_the_exact_gate_and_current_authority() {
    let source = claim(3, "source");
    let mut other_actor = source.clone();
    other_actor.scope.actor = actor("other");
    let older = PlacementClaim {
        epoch: epoch(2),
        ..source.clone()
    };
    let foreign_freeze = MigrationAttempt {
        id: MigrationId::new(positive(7)),
        source: other_actor.clone(),
        target: holder("target", "session"),
    };
    let exact_freeze = MigrationAttempt {
        id: MigrationId::new(positive(8)),
        source: source.clone(),
        target: holder("target", "session"),
    };
    let row = held(&source, 30);
    let current = view(&source.scope, &row, 10);
    let watch = PeerHealth::new(source.clone());
    let mut watch = report_contact(watch, &source, PeerContact::Unreachable);

    for (gate, expected) in [
        (SourceGate::Open(&source), LeaseLossRestriction::Admit),
        (
            SourceGate::Open(&other_actor),
            blocked(AdmissionRefusal::WrongGate, Ok(())),
        ),
        (
            SourceGate::Open(&older),
            blocked(AdmissionRefusal::WrongGate, Ok(())),
        ),
        (
            SourceGate::Frozen(&foreign_freeze),
            blocked(AdmissionRefusal::WrongGate, Ok(())),
        ),
        (
            SourceGate::Frozen(&exact_freeze),
            blocked(AdmissionRefusal::Frozen(exact_freeze.id), Ok(())),
        ),
        (
            SourceGate::Unavailable,
            blocked(AdmissionRefusal::GateUnavailable, Ok(())),
        ),
    ] {
        let observed = watch.observe_ownership(&current, gate);
        assert_eq!(observed.restriction, expected);
        assert_eq!(observed.health.contact(), PeerContact::Unreachable);
        assert_eq!(observed.health.loss(), None);
        watch = observed.health;
    }

    let wrong_row = Ownership::Vacant(epoch(90));
    for (authority, refusal) in [
        (AuthorityView::Unavailable, FenceRefusal::Unavailable),
        (
            view(&other_actor.scope, &wrong_row, 100),
            FenceRefusal::WrongScope,
        ),
    ] {
        let observed = watch.observe_ownership(&authority, SourceGate::Open(&source));
        assert_eq!(
            observed.restriction,
            blocked(AdmissionRefusal::Authority, Err(refusal))
        );
        assert_eq!(
            observed.health.follow_up(),
            PeerFollowUp::RepairRouteAndCheckAuthority
        );
        assert_eq!(observed.health.loss(), None);
        watch = observed.health;
    }

    let live = observe_row(watch, &source, &row, 11);
    assert_eq!(live.restriction, LeaseLossRestriction::Admit);
    let latest_contact = report_contact(live.health, &source, PeerContact::Reachable);
    let expired = observe_row(latest_contact, &source, &row, 30);
    assert_eq!(expired.health.contact(), PeerContact::Reachable);
    assert_eq!(expired.health.follow_up(), PeerFollowUp::ReconcilePriorWork);
    assert_eq!(
        expired.restriction,
        blocked(
            AdmissionRefusal::LeaseEnded,
            Err(FenceRefusal::Expired {
                at: AuthorityTime(30)
            })
        )
    );
}

#[test]
fn missing_older_and_contradictory_rows_keep_their_own_fence_refusals() {
    let source = claim(3, "source");
    let older_claim = claim(2, "old");
    let wrong_holder = claim(3, "wrong");
    let current = held(&source, 50);
    for row in [
        Ownership::Unassigned,
        Ownership::Vacant(epoch(2)),
        held(&older_claim, 50),
        held(&wrong_holder, 50),
    ] {
        let watch = PeerHealth::new(source.clone());
        let outcome = observe_row(watch, &source, &row, 1);
        assert_eq!(
            outcome.restriction,
            blocked(
                AdmissionRefusal::AuthorityRegression,
                view(&source.scope, &row, 1).check(&source)
            )
        );
        assert_eq!(outcome.health.loss(), None);
        let live = observe_row(outcome.health, &source, &current, 2);
        assert_eq!(
            live.restriction,
            blocked(AdmissionRefusal::AuthorityRegression, Ok(()))
        );
        let unavailable = live
            .health
            .observe_ownership(&AuthorityView::Unavailable, SourceGate::Open(&source));
        assert_eq!(
            unavailable.restriction,
            blocked(
                AdmissionRefusal::AuthorityRegression,
                Err(FenceRefusal::Unavailable)
            )
        );
        assert_eq!(
            unavailable.health.follow_up(),
            PeerFollowUp::ReconcileAuthority
        );
    }
}

#[test]
fn a_shortened_observed_renewal_is_conflict_and_keeps_the_last_deadline() {
    let source = claim(3, "source");
    let original = held(&source, 20);
    let renewed = held(&source, 100);
    let shortened = held(&source, 99);

    for (regressed_row, at) in [(&original, 21), (&shortened, 21)] {
        let before = observe_row(PeerHealth::new(source.clone()), &source, &original, 1);
        let after = observe_row(before.health, &source, &renewed, 10);
        assert_eq!(after.restriction, LeaseLossRestriction::Admit);
        let contradicts = observe_row(after.health, &source, regressed_row, at);
        assert_eq!(
            contradicts.restriction,
            blocked(
                AdmissionRefusal::AuthorityRegression,
                view(&source.scope, regressed_row, at).check(&source)
            )
        );
        assert_eq!(contradicts.health.loss(), None);
        assert_eq!(
            contradicts.health.follow_up(),
            PeerFollowUp::ReconcileAuthority
        );

        let still_closed = observe_row(contradicts.health, &source, &shortened, 99);
        assert_eq!(still_closed.health.loss(), None);
        let terminal = observe_row(still_closed.health, &source, &renewed, 100);
        assert_eq!(
            terminal.health.loss(),
            Some(OwnershipLoss::LeaseExpired {
                at: AuthorityTime(100)
            })
        );
    }
}

fn recovery<'claim>(
    watch: PeerHealth,
    replacement: &'claim PlacementClaim,
    row: &Ownership,
    now: u64,
) -> VolatileDecision<'claim> {
    VolatileLossPolicy::Reinitialize.decide(
        watch,
        replacement,
        &view(&replacement.scope, row, now),
        VolatileLossEvidence::Unproven,
    )
}

#[test]
fn volatile_recovery_preserves_the_refused_calls_higher_observation() {
    let source = claim(4, "source");
    let at_six = claim(6, "six");
    let at_seven = claim(7, "seven");
    let at_nine = claim(9, "nine");
    let watch = PeerHealth::new(source.clone());
    let observed = observe_row(watch, &source, &held(&at_six, 100), 10);
    let row_at_nine = held(&at_nine, 100);
    let refused = recovery(observed.health, &at_seven, &row_at_nine, 11);
    assert_eq!(
        refused.result.unwrap_err(),
        VolatileRefusal::ReplacementEpoch
    );
    assert_eq!(
        refused.prior_fence,
        view(&source.scope, &row_at_nine, 11).check(&source)
    );
    assert_eq!(
        refused.watch.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(6) })
    );
    let offered = held(&at_seven, 100);
    let raw = view(&source.scope, &offered, 12).check(&at_seven);
    assert_eq!(raw, Ok(()));
    let retry = recovery(refused.watch, &at_seven, &offered, 12);
    assert_eq!(
        retry.result.unwrap_err(),
        VolatileRefusal::AuthorityConflict
    );
    assert_eq!(retry.watch.follow_up(), PeerFollowUp::ReconcileAuthority);
}

#[test]
fn every_policy_rejects_a_replacement_below_the_observed_epoch() {
    let source = claim(4, "source");
    let at_six = held(&claim(6, "six"), 100);
    let at_seven = claim(7, "seven");
    let stale_row = held(&at_seven, 100);
    let at_nine = held(&claim(9, "nine"), 100);
    let stale_view = view(&source.scope, &stale_row, 13);
    assert_eq!(stale_view.check(&at_seven), Ok(()));

    for policy in VOLATILE_POLICIES {
        for evidence in [
            VolatileLossEvidence::Unproven,
            VolatileLossEvidence::Destroyed(&source),
        ] {
            let watch = PeerHealth::new(source.clone());
            let six = observe_row(watch, &source, &at_six, 11);
            let nine = observe_row(six.health, &source, &at_nine, 12);
            let stale = policy.decide(nine.health, &at_seven, &stale_view, evidence);
            assert_eq!(
                stale.result.unwrap_err(),
                VolatileRefusal::AuthorityConflict
            );
            assert_eq!(
                stale.watch.loss(),
                Some(OwnershipLoss::Superseded { newer: epoch(6) })
            );
            assert_eq!(stale.prior_fence, stale_view.check(&source));
        }
    }
}

#[test]
fn only_the_live_holder_of_the_retained_epoch_is_eligible() {
    let source = claim(3, "source");
    let replacement = claim(4, "replacement");
    let other_holder = claim(4, "other-at-four");
    let current = held(&replacement, 100);
    let different = held(&other_holder, 100);

    let initial = || observe_row(PeerHealth::new(source.clone()), &source, &current, 10).health;
    let same = recovery(initial(), &replacement, &current, 11);
    let accepted = same.result.unwrap();
    assert!(std::ptr::eq(
        accepted.replacement(),
        std::ptr::from_ref(&replacement)
    ));

    let wrong_offer = recovery(initial(), &other_holder, &current, 11);
    assert_eq!(
        wrong_offer.result.unwrap_err(),
        VolatileRefusal::ReplacementEpoch
    );
    let conflicting_row = recovery(initial(), &other_holder, &different, 11);
    assert_eq!(
        conflicting_row.result.unwrap_err(),
        VolatileRefusal::AuthorityConflict
    );

    for closure in [Ownership::Vacant(epoch(4)), held(&replacement, 100)] {
        let closed = recovery(initial(), &replacement, &closure, 100);
        assert_eq!(
            closed.result.unwrap_err(),
            VolatileRefusal::ReplacementEpoch
        );
        let restored = held(&replacement, 120);
        let stale = recovery(closed.watch, &replacement, &restored, 101);
        assert_eq!(
            stale.result.unwrap_err(),
            VolatileRefusal::AuthorityConflict
        );
        assert_eq!(
            stale.watch.loss(),
            Some(OwnershipLoss::Superseded { newer: epoch(4) })
        );
    }

    let expired = held(&replacement, 100);
    let witnessed = observe_row(initial(), &source, &expired, 100);
    let repeated = observe_row(witnessed.health, &source, &expired, 101);
    assert_eq!(
        repeated.health.follow_up(),
        PeerFollowUp::ReconcilePriorWork
    );
    let changed_deadline = held(&replacement, 101);
    let altered = observe_row(repeated.health, &source, &changed_deadline, 102);
    assert_eq!(altered.health.follow_up(), PeerFollowUp::ReconcileAuthority);
}

#[test]
fn an_earlier_clock_cannot_restore_a_lease_at_the_same_epoch() {
    let source = claim(3, "source");
    let replacement = claim(4, "replacement");
    let row = held(&replacement, 100);
    let source_watch = PeerHealth::new(source.clone());
    let live = observe_row(source_watch, &source, &row, 10);
    let expired = observe_row(live.health, &source, &row, 100);
    let stale = view(&source.scope, &row, 50);
    assert_eq!(stale.check(&replacement), Ok(()));
    let recovered = VolatileLossPolicy::Reinitialize.decide(
        expired.health,
        &replacement,
        &stale,
        VolatileLossEvidence::Unproven,
    );
    assert_eq!(
        recovered.result.unwrap_err(),
        VolatileRefusal::AuthorityConflict
    );
    assert_eq!(
        recovered.watch.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(4) })
    );
}

#[test]
fn renewed_authority_can_advance_but_each_conflict_raises_the_bar() {
    let source = claim(3, "source");
    let at_four = claim(4, "four");
    let at_five = claim(5, "five");
    let at_six = claim(6, "six");
    let at_seven = claim(7, "seven");
    let row_four = held(&at_four, 100);
    let row_five = held(&at_five, 100);
    let row_six = held(&at_six, 100);
    let initial = || {
        let observed = observe_row(PeerHealth::new(source.clone()), &source, &row_four, 20);
        observe_row(observed.health, &source, &held(&source, 100), 21).health
    };

    let four = recovery(initial(), &at_four, &row_four, 22);
    assert_eq!(four.result.unwrap_err(), VolatileRefusal::AuthorityConflict);
    let five = recovery(initial(), &at_five, &row_five, 22);
    assert!(five.result.is_ok());
    assert_eq!(five.watch.follow_up(), PeerFollowUp::ReconcileAuthority);
    let unavailable = VolatileLossPolicy::Unrecoverable.decide(
        initial(),
        &at_five,
        &AuthorityView::Unavailable,
        VolatileLossEvidence::Unproven,
    );
    assert_eq!(
        unavailable.result.unwrap_err(),
        VolatileRefusal::ReplacementFence(FenceRefusal::Unavailable)
    );
    assert_eq!(unavailable.prior_fence, Err(FenceRefusal::Unavailable));

    let regressed_clock = recovery(initial(), &at_five, &row_five, 19);
    assert_eq!(
        regressed_clock.result.unwrap_err(),
        VolatileRefusal::AuthorityConflict
    );
    let equal_clock = recovery(initial(), &at_five, &row_five, 20);
    assert!(equal_clock.result.is_ok());

    let six = recovery(initial(), &at_six, &row_six, 30);
    assert!(six.result.is_ok());
    let later_conflict = observe_row(six.watch, &source, &row_five, 31);
    let six_again = recovery(later_conflict.health, &at_six, &row_six, 32);
    assert_eq!(
        six_again.result.unwrap_err(),
        VolatileRefusal::AuthorityConflict
    );
    let seven = recovery(six_again.watch, &at_seven, &held(&at_seven, 100), 33);
    assert!(seven.result.is_ok());
    assert_eq!(
        seven.watch.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(4) })
    );
    assert_eq!(seven.watch.follow_up(), PeerFollowUp::ReconcileAuthority);
}

#[test]
fn volatile_refusals_keep_scope_claim_and_loss_evidence_distinct() {
    let source = claim(4, "source");
    let replacement = claim(7, "replacement");
    let row = held(&replacement, 100);
    let offered = view(&source.scope, &row, 20);
    let mut other_actor = claim(7, "elsewhere");
    other_actor.scope.actor = actor("another-actor");
    let same_holder = PlacementClaim {
        epoch: epoch(7),
        ..source.clone()
    };
    let wrong_scope = VolatileLossPolicy::Reinitialize.decide(
        PeerHealth::new(source.clone()),
        &other_actor,
        &offered,
        VolatileLossEvidence::Unproven,
    );
    assert_eq!(wrong_scope.result.unwrap_err(), VolatileRefusal::WrongScope);
    assert_eq!(wrong_scope.prior_fence, offered.check(&source));
    assert_eq!(
        wrong_scope.watch.loss(),
        Some(OwnershipLoss::Superseded { newer: epoch(7) })
    );
    let same = recovery(wrong_scope.watch, &same_holder, &row, 21);
    assert_eq!(same.result.unwrap_err(), VolatileRefusal::SameHolder);

    let different_epoch = claim(3, "source");
    let wrong_loss = VolatileLossPolicy::Reinitialize.decide(
        same.watch,
        &replacement,
        &view(&source.scope, &row, 22),
        VolatileLossEvidence::Destroyed(&different_epoch),
    );
    assert_eq!(
        wrong_loss.result.unwrap_err(),
        VolatileRefusal::WrongLossEvidence
    );

    for old in [claim(3, "old"), claim(4, "different")] {
        let rejected = recovery(PeerHealth::new(source.clone()), &old, &row, 20);
        assert_eq!(
            rejected.result.unwrap_err(),
            VolatileRefusal::ReplacementEpoch
        );
    }

    let watch = PeerHealth::new(source.clone());
    let lost_contact = report_contact(watch, &source, PeerContact::Unreachable);
    let source_row = held(&source, 100);
    let before_loss = observe_row(lost_contact, &source, &source_row, 1);
    let no_loss = recovery(before_loss.health, &replacement, &source_row, 2);
    assert_eq!(
        no_loss.result.unwrap_err(),
        VolatileRefusal::PriorLeaseUnresolved
    );
    assert_eq!(no_loss.prior_fence, Ok(()));
    let unrelated = view(&other_actor.scope, &row, 20);
    let foreign = VolatileLossPolicy::Reinitialize.decide(
        no_loss.watch,
        &replacement,
        &unrelated,
        VolatileLossEvidence::Unproven,
    );
    assert_eq!(
        foreign.result.unwrap_err(),
        VolatileRefusal::PriorLeaseUnresolved
    );
    assert_eq!(foreign.prior_fence, Err(FenceRefusal::WrongScope));

    let later = claim(8, "later");
    let not_committed = recovery(foreign.watch, &later, &row, 20);
    assert_eq!(
        not_committed.result.unwrap_err(),
        VolatileRefusal::ReplacementFence(offered.check(&later).unwrap_err())
    );
    let vacated = Ownership::Vacant(epoch(7));
    let refused = recovery(not_committed.watch, &later, &vacated, 21);
    assert_eq!(
        refused.result.unwrap_err(),
        VolatileRefusal::ReplacementFence(FenceRefusal::Vacant {
            last_issued: Some(epoch(7))
        })
    );
}

#[test]
fn every_volatile_policy_preserves_abandoned_or_exactly_destroyed_state() {
    let source = claim(4, "source");
    let replacement = claim(6, "replacement");
    let row = held(&replacement, 100);
    for policy in VOLATILE_POLICIES {
        for (evidence, expected) in [
            (VolatileLossEvidence::Unproven, VolatileState::Abandoned),
            (
                VolatileLossEvidence::Destroyed(&source),
                VolatileState::Lost,
            ),
        ] {
            let watch = report_contact(
                PeerHealth::new(source.clone()),
                &source,
                PeerContact::Unreachable,
            );
            let before_loss = policy.decide(
                watch,
                &replacement,
                &AuthorityView::Unavailable,
                VolatileLossEvidence::Destroyed(&source),
            );
            assert_eq!(
                before_loss.result.unwrap_err(),
                VolatileRefusal::PriorLeaseUnresolved
            );
            let decision = policy.decide(
                before_loss.watch,
                &replacement,
                &view(&source.scope, &row, 21),
                evidence,
            );
            let recovery = decision.result.unwrap();
            assert_eq!(recovery.policy(), policy);
            assert_eq!(recovery.prior(), expected);
            assert_eq!(decision.watch.contact(), PeerContact::Unreachable);
            assert_eq!(
                decision.watch.state(),
                PeerHealthState::LeaseEnded(OwnershipLoss::Superseded { newer: epoch(6) })
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum LeaseEnd {
    Expired,
    Released,
    Superseded,
}

proptest! {
    #[test]
    fn newer_authority_rows_preserve_the_original_loss_and_fence_older_replacements(
        leases in prop::collection::vec((1_u64..6, 1_u64..8), 2..12),
        clock_delta in 1_u64..16,
    ) {
        let source = claim(1, "source");
        let mut state = PeerHealth::new(source.clone());
        let mut highest = 1;
        let mut earliest_loss = None;
        let mut now = 1;
        for (advance, term) in leases {
            now += clock_delta;
            highest += advance;
            let incoming = claim(highest, &format!("session-{highest}"));
            let row = held(&incoming, now + term);
            let end = *earliest_loss.get_or_insert(OwnershipLoss::Superseded { newer: incoming.epoch });
            let observed = observe_row(state, &source, &row, now);
            prop_assert_eq!(observed.health.loss(), Some(end));
            prop_assert_eq!(observed.health.state(), PeerHealthState::LeaseEnded(end));
            prop_assert_eq!(observed.health.follow_up(), PeerFollowUp::ReconcilePriorWork);
            state = observed.health;
        }

        let stale = claim(highest - 1, "another-session");
        let stale_row = held(&stale, now + 10);
        let outdated = view(&source.scope, &stale_row, now + 1);
        prop_assert_eq!(outdated.check(&stale), Ok(()));
        let decision = VolatileLossPolicy::Reinitialize.decide(
            state, &stale, &outdated, VolatileLossEvidence::Destroyed(&source),
        );
        prop_assert_eq!(decision.result.unwrap_err(), VolatileRefusal::AuthorityConflict);
        prop_assert_eq!(decision.watch.loss(), earliest_loss);
        prop_assert_eq!(decision.watch.follow_up(), PeerFollowUp::ReconcileAuthority);
    }

    #[test]
    fn partition_and_rejoin_schedules_match_authority_history(
        epochs in prop::collection::vec(
            (1_u64..8, prop_oneof![Just(LeaseEnd::Expired), Just(LeaseEnd::Released), Just(LeaseEnd::Superseded)]),
            2..8
        ),
        contacts in prop::collection::vec(
            (prop_oneof![Just(PeerContact::Reachable), Just(PeerContact::Suspected), Just(PeerContact::Unreachable)], any::<bool>()),
            2..12
        ),
    ) {
        let mut generation = 1;
        for (term, ending) in epochs {
            let source = claim(generation, &format!("session-{generation}"));
            let mut watch = PeerHealth::new(source.clone());
            let mut deadline = term + 1;
            let mut now = 1;

            for &(contact, available) in &contacts {
                let follow_up = match contact {
                    PeerContact::Reachable => PeerFollowUp::Monitor,
                    PeerContact::Suspected => PeerFollowUp::ProbeAndCheckAuthority,
                    PeerContact::Unreachable => PeerFollowUp::RepairRouteAndCheckAuthority,
                };
                watch = report_contact(watch, &source, contact);
                prop_assert_eq!(watch.contact(), contact);
                prop_assert_eq!(watch.state(), PeerHealthState::Contact(contact));
                prop_assert_eq!(watch.follow_up(), follow_up);
                prop_assert_eq!(watch.loss(), None);

                let observed = if available {
                    observe_row(watch, &source, &held(&source, deadline), now)
                } else {
                    watch.observe_ownership(&AuthorityView::Unavailable, SourceGate::Open(&source))
                };
                let expected = if available {
                    LeaseLossRestriction::Admit
                } else {
                    blocked(AdmissionRefusal::Authority, Err(FenceRefusal::Unavailable))
                };
                prop_assert_eq!(observed.restriction, expected);
                watch = observed.health;

                deadline += term;
                now += 1;
                let renewal = observe_row(watch, &source, &held(&source, deadline), now);
                prop_assert_eq!(renewal.restriction, LeaseLossRestriction::Admit);
                watch = renewal.health;
            }

            let next = claim(generation + 1, &format!("session-{}", generation + 1));
            let (row, at, expected) = match ending {
                LeaseEnd::Expired => (
                    held(&source, deadline),
                    deadline,
                    OwnershipLoss::LeaseExpired { at: AuthorityTime(deadline) },
                ),
                LeaseEnd::Released => (
                    Ownership::Vacant(epoch(generation)),
                    now,
                    OwnershipLoss::Released,
                ),
                LeaseEnd::Superseded => (
                    Ownership::Vacant(next.epoch),
                    now,
                    OwnershipLoss::Superseded { newer: next.epoch },
                ),
            };
            let observed = observe_row(watch, &source, &row, at);
            prop_assert_eq!(
                observed.restriction,
                blocked(AdmissionRefusal::LeaseEnded, view(&source.scope, &row, at).check(&source))
            );
            prop_assert_eq!(observed.health.loss(), Some(expected));
            prop_assert_eq!(observed.health.state(), PeerHealthState::LeaseEnded(expected));
            prop_assert_eq!(observed.health.follow_up(), PeerFollowUp::ReconcilePriorWork);

            let rejoined = report_contact(observed.health, &source, PeerContact::Reachable);
            let stale_row = held(&source, at + term + 2);
            let late = observe_row(rejoined, &source, &stale_row, at + 1);
            prop_assert_eq!(late.restriction, blocked(AdmissionRefusal::AuthorityRegression, Ok(())));
            prop_assert_eq!(late.health.contact(), PeerContact::Reachable);
            prop_assert_eq!(late.health.loss(), Some(expected));
            prop_assert_eq!(late.health.follow_up(), PeerFollowUp::ReconcileAuthority);
            generation += if matches!(ending, LeaseEnd::Superseded) { 2 } else { 1 };
        }
    }
}
