use crate::domain::auth::AuthorityTime;
use crate::placement::{
    AdmissionRefusal, AuthorityView, CutoverProposal, CutoverRefusal, CutoverView, FenceRefusal,
    LeaseLossRestriction, MigrationAttempt, MigrationCutover, MigrationId, MigrationImage,
    MigrationRecovery, Ownership, PeerHealth, PlacementClaim, PlacementRefusal, PlacementRequest,
    PlacementScope, Quiescence, QuiescenceProgress, QuiescenceRefusal, SourceGate,
    VolatileLossEvidence, VolatileLossPolicy, VolatileState,
};

use super::{Migration, holder, positive, report, view};

// This reference store models the commit and handoff ordering assigned to #511.
struct Slot<'row> {
    scope: &'row PlacementScope,
    row: &'row Ownership,
    gate: SourceGate<'row>,
    handoff: Option<Handoff<'row>>,
}

struct Handoff<'attempt> {
    attempt: &'attempt MigrationAttempt,
    target: PlacementClaim,
    recovery: MigrationRecovery,
}

#[derive(Debug, Eq, PartialEq)]
enum CommitRefusal {
    ChangedAttempt,
    Fence(FenceRefusal),
}

impl<'row> Slot<'row> {
    fn frozen(migration: &'row Migration) -> Self {
        Self {
            scope: &migration.attempt.source.scope,
            row: &migration.row,
            gate: SourceGate::Frozen(&migration.attempt),
            handoff: None,
        }
    }

    fn authority(&self, now: u64) -> AuthorityView<'row> {
        view(self.scope, self.row, now)
    }

    fn commit(
        &mut self,
        now: u64,
        proposal: &'row CutoverProposal<'row>,
    ) -> Result<(), CommitRefusal> {
        let SourceGate::Frozen(active) = self.gate else {
            return Err(CommitRefusal::ChangedAttempt);
        };
        if active != proposal.attempt() {
            return Err(CommitRefusal::ChangedAttempt);
        }
        self.authority(now)
            .check(&active.source)
            .map_err(CommitRefusal::Fence)?;
        let row = proposal.ownership();
        let target = view(self.scope, row, now)
            .grant()
            .map_err(CommitRefusal::Fence)?
            .into_claim();

        self.handoff = Some(Handoff {
            attempt: active,
            target,
            recovery: proposal.recovery(),
        });
        self.row = row;
        Ok(())
    }

    fn admit_target(&mut self, now: u64, claim: &'row PlacementClaim) -> Result<(), FenceRefusal> {
        self.authority(now).check(claim)?;
        self.handoff = None;
        self.gate = SourceGate::Open(claim);
        Ok(())
    }

    fn recover(
        &self,
        now: u64,
        claim: &PlacementClaim,
        image: &Image<'_>,
    ) -> Result<Option<u64>, FenceRefusal> {
        self.authority(now).check(claim)?;
        Ok(self.handoff.as_ref().and_then(|handoff| {
            (handoff.attempt == image.attempt
                && handoff.target.epoch <= claim.epoch
                && handoff.recovery == MigrationRecovery::VolatileRecoverable)
                .then_some(image.value)
        }))
    }
}

#[test]
fn an_issued_proposal_cannot_commit_after_retry_or_source_expiry() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let retry = MigrationAttempt {
        id: MigrationId::new(positive(3)),
        source: attempt.source.clone(),
        target: attempt.target.clone(),
    };
    let policy = migration.admission.policy();
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    let quiesced = cutover
        .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
        .unwrap();
    let proposal = quiesced
        .propose(
            &migration.cutover_view(2),
            migration.admission.candidacy(&policy, &attempt.target),
        )
        .unwrap();

    let mut aborted = Slot::frozen(&migration);
    aborted.gate = SourceGate::Open(&attempt.source);
    let after_abort = aborted.commit(3, &proposal);
    assert_eq!(after_abort, Err(CommitRefusal::ChangedAttempt));
    assert_eq!(aborted.row, &migration.row);
    assert!(aborted.handoff.is_none());

    aborted.gate = SourceGate::Frozen(&retry);
    let after_retry = aborted.commit(4, &proposal);
    assert_eq!(after_retry, Err(CommitRefusal::ChangedAttempt));
    assert_eq!(aborted.row, &migration.row);
    assert!(aborted.handoff.is_none());

    let mut expired = Slot::frozen(&migration);
    let after_deadline = expired.commit(20, &proposal);
    assert_eq!(
        after_deadline,
        Err(CommitRefusal::Fence(FenceRefusal::Expired {
            at: AuthorityTime(20)
        }))
    );
    assert_eq!(expired.row, &migration.row);
    assert!(expired.handoff.is_none());
}

#[test]
fn unknown_commit_keeps_the_source_frozen_and_recovery_uses_the_committed_row() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let cutover = MigrationCutover::begin(attempt, &migration.authority(1)).unwrap();
    let quiesced = cutover
        .quiesce(report(attempt, MigrationImage::VolatileRecoverable))
        .unwrap();
    let policy = migration.admission.policy();
    let target = || migration.admission.candidacy(&policy, &attempt.target);
    let proposal = quiesced
        .propose(&migration.cutover_view(2), target())
        .unwrap();

    let mut slot = Slot::frozen(&migration);
    let still_frozen =
        PeerHealth::new(attempt.source.clone()).observe_ownership(&slot.authority(3), slot.gate);
    assert_eq!(
        still_frozen.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::Frozen(attempt.id),
            authority: Ok(()),
        }
    );
    let offered = view(slot.scope, proposal.ownership(), 3).grant().unwrap();
    let provisional = slot.authority(3).check(offered.claim());
    assert!(matches!(provisional, Err(FenceRefusal::Epoch(_))));
    assert!(slot.handoff.is_none());

    // The same lost response can also follow an actual commit.
    slot.commit(3, &proposal).unwrap();
    let committed = CutoverView {
        authority: slot.authority(4),
        gate: slot.gate,
    };
    let prior_fence = committed.authority.check(&attempt.source).unwrap_err();
    let replay = quiesced.propose(&committed, target());
    assert_eq!(
        replay.unwrap_err(),
        CutoverRefusal::Placement(PlacementRefusal::Fence(prior_fence))
    );
    let current = committed.authority.check(offered.claim());
    assert_eq!(current, Ok(()));
    let handoff = slot.handoff.as_ref().unwrap();
    assert_eq!(handoff.target, *offered.claim());
    assert_eq!(handoff.attempt.id, attempt.id);
}

struct Image<'attempt> {
    attempt: &'attempt MigrationAttempt,
    value: u64,
}

enum Drain {
    Enqueued { increment: u64 },
    Executed,
    Acknowledged,
    Captured,
}

struct Source<'attempt> {
    attempt: &'attempt MigrationAttempt,
    value: u64,
    drain: Drain,
}

impl<'attempt> Source<'attempt> {
    fn report(&self) -> Quiescence<'attempt> {
        match self.drain {
            Drain::Enqueued { .. } | Drain::Executed => Quiescence {
                commands: QuiescenceProgress::Pending,
                ..report(self.attempt, MigrationImage::Pending)
            },
            Drain::Acknowledged => report(self.attempt, MigrationImage::Pending),
            Drain::Captured => report(self.attempt, MigrationImage::VolatileRecoverable),
        }
    }

    fn execute(&mut self) {
        let Drain::Enqueued { increment } = self.drain else {
            panic!("expected an enqueued increment");
        };
        self.value += increment;
        self.drain = Drain::Executed;
    }

    fn acknowledge(&mut self) {
        assert!(matches!(self.drain, Drain::Executed));
        self.drain = Drain::Acknowledged;
    }

    fn capture(&mut self) -> Image<'attempt> {
        assert!(matches!(self.drain, Drain::Acknowledged));
        self.drain = Drain::Captured;
        Image {
            attempt: self.attempt,
            value: self.value,
        }
    }
}

#[test]
fn final_volatile_image_remains_recoverable_until_target_admission() {
    let migration = Migration::new(3, 20);
    let attempt = &migration.attempt;
    let authority = migration.authority(1);
    let admitted = PeerHealth::new(attempt.source.clone())
        .observe_ownership(&authority, SourceGate::Open(&attempt.source));
    assert_eq!(admitted.restriction, LeaseLossRestriction::Admit);
    let mut source = Source {
        attempt,
        value: 7,
        drain: Drain::Enqueued { increment: 1 },
    };
    let speculative_image = source.value;
    let cutover = MigrationCutover::begin(attempt, &authority).unwrap();
    let reservation_cleared = cutover.quiesce(source.report());
    assert_eq!(
        reservation_cleared.unwrap_err(),
        QuiescenceRefusal::CommandsPending
    );
    let blocked = admitted
        .health
        .observe_ownership(&authority, SourceGate::Frozen(attempt));
    assert_eq!(
        blocked.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::Frozen(attempt.id),
            authority: Ok(())
        }
    );
    source.execute();
    let unacknowledged = cutover.quiesce(source.report());
    assert_eq!(
        unacknowledged.unwrap_err(),
        QuiescenceRefusal::CommandsPending
    );
    source.acknowledge();
    let awaiting_capture = cutover.quiesce(source.report());
    assert_eq!(
        awaiting_capture.unwrap_err(),
        QuiescenceRefusal::StatePending
    );
    let image = source.capture();
    let quiesced = cutover.quiesce(source.report()).unwrap();
    let policy = migration.admission.policy();
    let proposal = quiesced
        .propose(
            &migration.cutover_view(2),
            migration.admission.candidacy(&policy, &attempt.target),
        )
        .unwrap();
    assert_eq!(proposal.recovery(), MigrationRecovery::VolatileRecoverable);
    let mut committed = Slot::frozen(&migration);
    committed.commit(2, &proposal).unwrap();
    let target = committed.authority(2).grant().unwrap().into_claim();
    let fresh = holder("node", "replacement");
    let replacement_row = committed
        .authority(3)
        .decide(PlacementRequest::Supersede {
            expected: &target,
            replacement: migration.admission.candidacy(&policy, &fresh),
        })
        .unwrap();

    recover_across_admission(&migration, &proposal, &replacement_row, &target, &image);
    assert_eq!(speculative_image, 7);
}

fn recover_across_admission<'row>(
    migration: &'row Migration,
    proposal: &'row CutoverProposal<'row>,
    replacement_row: &'row Ownership,
    target: &'row PlacementClaim,
    image: &Image<'_>,
) {
    let mut before = Slot::frozen(migration);
    before.commit(2, proposal).unwrap();
    before.row = replacement_row;
    let replacement = before.authority(3).grant().unwrap().into_claim();
    let stale = before.recover(3, target, image);
    assert!(matches!(stale, Err(FenceRefusal::Epoch(_))));
    let wrong_attempt = MigrationAttempt {
        id: MigrationId::new(positive(1)),
        source: image.attempt.source.clone(),
        target: image.attempt.target.clone(),
    };
    let unrelated = Image {
        attempt: &wrong_attempt,
        value: image.value,
    };
    let stale_image = before.recover(3, &replacement, &unrelated);
    assert_eq!(stale_image, Ok(None));
    let recovered = before.recover(3, &replacement, image);
    assert_eq!(recovered, Ok(Some(8)));

    let mut after = Slot::frozen(migration);
    after.commit(2, proposal).unwrap();
    let closed = PeerHealth::new(target.clone()).observe_ownership(&after.authority(2), after.gate);
    assert_eq!(
        closed.restriction,
        LeaseLossRestriction::Blocked {
            reason: AdmissionRefusal::WrongGate,
            authority: Ok(())
        }
    );
    let loaded = after.recover(2, target, image).unwrap().unwrap();
    after.admit_target(2, target).unwrap();
    let ready = closed
        .health
        .observe_ownership(&after.authority(2), after.gate);
    let live = match ready.restriction {
        LeaseLossRestriction::Admit => loaded + 1,
        blocked @ LeaseLossRestriction::Blocked { .. } => {
            panic!("the increment requires an open target gate: {blocked:?}")
        }
    };
    after.row = replacement_row;
    let old_image = after.recover(3, &replacement, image);
    assert_eq!(old_image, Ok(None));
    let decision = VolatileLossPolicy::Reinitialize.decide(
        ready.health,
        &replacement,
        &after.authority(3),
        VolatileLossEvidence::Unproven,
    );
    assert_eq!(live, 9);
    assert_eq!(decision.result.unwrap().prior(), VolatileState::Abandoned);
}
