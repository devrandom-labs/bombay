use std::future::{Future, ready};
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

#[cfg(feature = "durable")]
use behavior::{Actions, BehaviorActed, Never};
#[cfg(feature = "durable")]
use behavior_actors::StopOnShutdown;
#[cfg(feature = "durable")]
use parking_lot::Mutex;
#[cfg(feature = "durable")]
use tokio::runtime::Handle as RuntimeHandle;
#[cfg(feature = "durable")]
use tokio::sync::{oneshot, watch};

#[cfg(feature = "durable")]
use crate::actors::ActorExt;
#[cfg(feature = "durable")]
use crate::address::{ApplicationAddresses, MailAddr};
#[cfg(feature = "durable")]
use crate::entity::{
    DirectoryConfig, Entities, EntityCapacity, EntityDefinition, EntityHost, EntityId,
    InstalledEntityFamily, Passivation,
};
#[cfg(feature = "durable")]
use crate::local::mailbox::MailboxCapacity;
#[cfg(feature = "durable")]
use crate::topology::AppSpaces;

use super::{ReminderDispatcher, ScopeCursor, is_stale_on_fence};
use crate::domain::durable::{DeduplicationLookup, ReminderLookup};
use crate::ports::reminder::{
    ActionableReminders, CatchUpPolicy, CommandGeneration, DecodedReminderCommand,
    FixedPersistentClock, HostingEpoch, IneligibleCommandGeneration, OwnedInvalidReminder,
    OwnedReminderClaim, OwnedReminderClaimWrite, OwnedReminderDelivery, OwnedReminderHead,
    OwnedReminderHorizon, OwnedReminderKey, OwnedReminderProgress, OwnedReminderToken,
    OwnedStreamScope, PaginationStatus, PersistentTimestamp, ReminderAuthority,
    ReminderClaimProposal, ReminderCommandDecodeError, ReminderCommit, ReminderConfigError,
    ReminderConsumptionProposal, ReminderCursor, ReminderCycleReport, ReminderDecision,
    ReminderDeliveryOutcome, ReminderDeliveryPort, ReminderDispatch, ReminderDispatcherConfig,
    ReminderDispatcherError, ReminderDispatcherHandle, ReminderDraft, ReminderGeneration,
    ReminderItemFailure, ReminderPending, ReminderPort, ReminderRecord, ReminderRefusal,
    ReminderSchedule, ReminderScheduleMachine, ReminderShutdownReason, ReminderShutdownReport,
    ReminderSnapshot, SystemPersistentClock, canonical_reminder_command_bytes,
};

fn test_epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn test_gen(value: u64) -> CommandGeneration {
    CommandGeneration::new(NonZeroU64::new(value).expect("non-zero command generation"))
}

fn test_rem_gen(value: u64) -> ReminderGeneration {
    ReminderGeneration::new(NonZeroU64::new(value).expect("non-zero reminder generation"))
        .expect("within 63-bit reminder generation namespace")
}

fn test_scope(entity: &[u8]) -> OwnedStreamScope {
    OwnedStreamScope::new("prod", "billing", entity)
}

fn test_key(scope: &OwnedStreamScope, id: &[u8]) -> OwnedReminderKey {
    OwnedReminderKey::new(scope.clone(), id)
}

fn assert_boundary_traits<T: Send + Sync + Unpin + 'static>() {}

#[test]
fn public_reminder_types_are_send_sync_unpin_static() {
    assert_boundary_traits::<OwnedReminderKey>();
    assert_boundary_traits::<OwnedReminderToken>();
    assert_boundary_traits::<OwnedReminderClaim>();
    assert_boundary_traits::<OwnedReminderClaimWrite>();
    assert_boundary_traits::<OwnedReminderProgress>();
    assert_boundary_traits::<OwnedReminderHead>();
    assert_boundary_traits::<OwnedInvalidReminder>();
    assert_boundary_traits::<OwnedReminderDelivery>();
    assert_boundary_traits::<OwnedReminderHorizon>();
    assert_boundary_traits::<ReminderDraft>();
    assert_boundary_traits::<ReminderRecord>();
    assert_boundary_traits::<DecodedReminderCommand>();
    assert_boundary_traits::<ReminderCommandDecodeError>();
    assert_boundary_traits::<ReminderClaimProposal>();
    assert_boundary_traits::<ReminderConsumptionProposal>();
    assert_boundary_traits::<ReminderDispatch>();
    assert_boundary_traits::<ActionableReminders>();
    assert_boundary_traits::<ReminderSnapshot>();
    assert_boundary_traits::<ReminderCommit>();
    assert_boundary_traits::<ReminderDeliveryOutcome>();
    assert_boundary_traits::<SystemPersistentClock>();
    assert_boundary_traits::<FixedPersistentClock>();
    assert_boundary_traits::<ReminderConfigError>();
    assert_boundary_traits::<ReminderDispatcherConfig>();
    assert_boundary_traits::<PaginationStatus>();
    assert_boundary_traits::<ReminderItemFailure<io::Error, io::Error>>();
    assert_boundary_traits::<ReminderCycleReport<io::Error, io::Error>>();
    assert_boundary_traits::<ReminderDispatcherError<io::Error>>();
    assert_boundary_traits::<ReminderShutdownReason>();
    assert_boundary_traits::<ReminderShutdownReport>();
    assert_boundary_traits::<ReminderDispatcherHandle>();
    assert_boundary_traits::<ReminderDispatcher<MidBatchFenceStore, ConsumingDelivery>>();
}

#[test]
fn owned_head_next_due_after_and_cursor_after_recorded_claim_delegate_to_layer_2a() {
    let scope = test_scope(b"acct-1");
    let key = test_key(&scope, b"once");
    let once_due = PersistentTimestamp::from_unix_millis(5_000);
    let once_head = OwnedReminderHead::scheduled(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due: once_due },
    )
    .expect("valid once head");

    assert_eq!(
        once_head.next_due_after(PersistentTimestamp::from_unix_millis(4_999)),
        Some(once_due)
    );
    assert_eq!(once_head.next_due_after(once_due), None);
    assert_eq!(once_head.cursor_after_recorded_claim(), None);

    let once_original =
        canonical_reminder_command_bytes(&key, test_rem_gen(1), 0, once_due, b"charge");
    let once_claimed = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due: once_due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(0, 0, test_gen(1), test_epoch(3)),
            once_original,
        )),
    )
    .expect("valid claimed once head");
    assert_eq!(
        once_claimed.next_due_after(PersistentTimestamp::from_unix_millis(0)),
        None
    );
    assert_eq!(
        once_claimed.cursor_after_recorded_claim(),
        Some(ReminderCursor::Complete { last: 0 })
    );

    let periodic_schedule = ReminderSchedule::Periodic {
        first: PersistentTimestamp::from_unix_millis(1_000),
        interval_ms: NonZeroU64::new(500).expect("non-zero interval"),
        catch_up: CatchUpPolicy::BoundedReplay {
            max_ticks: NonZeroUsize::new(3).expect("non-zero max ticks"),
        },
    };
    let periodic_key = test_key(&scope, b"periodic");
    let periodic_original = canonical_reminder_command_bytes(
        &periodic_key,
        test_rem_gen(2),
        2,
        PersistentTimestamp::from_unix_millis(2_000),
        b"tick",
    );
    let periodic_claimed = OwnedReminderHead::restore(
        periodic_key.clone(),
        test_rem_gen(2),
        periodic_schedule,
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(2, 4, test_gen(7), test_epoch(5)),
            periodic_original,
        )),
    )
    .expect("valid claimed periodic head");
    assert_eq!(
        periodic_claimed.cursor_after_recorded_claim(),
        Some(ReminderCursor::Replay {
            next: 3,
            through: 4,
        })
    );

    let complete_periodic = OwnedReminderHead::restore(
        periodic_key,
        test_rem_gen(2),
        ReminderSchedule::Periodic {
            first: PersistentTimestamp::from_unix_millis(u64::MAX - 500),
            interval_ms: NonZeroU64::new(1_000).expect("non-zero interval"),
            catch_up: CatchUpPolicy::SkipMissed,
        },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(0, 0, test_gen(1), test_epoch(1)),
            b"end".as_slice(),
        )),
    )
    .expect("valid final periodic tick");
    assert_eq!(
        complete_periodic.cursor_after_recorded_claim(),
        Some(ReminderCursor::Complete { last: 0 })
    );
}

#[test]
fn claim_proposal_matches_layer_2a_check_precedence() {
    let scope = test_scope(b"entity-check");
    let other_scope = test_scope(b"entity-other");
    let key = test_key(&scope, b"r1");
    let other_key = test_key(&scope, b"r2");
    let due = PersistentTimestamp::from_unix_millis(100);
    let head =
        OwnedReminderHead::scheduled(key.clone(), test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("valid head");
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");

    let head_view = head.as_head();
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(1));
    let decision = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(1))),
            &head_view,
            due,
            &window,
        )
        .expect("poll produces claim write");
    let ReminderDecision::Write(update) = decision else {
        panic!("expected ReminderDecision::Write");
    };
    let claim_proposal = ReminderClaimProposal::from_update(update, b"body");

    assert_eq!(
        claim_proposal.check(&other_scope, Some(test_epoch(1)), Some(&head), &horizon),
        Err(ReminderRefusal::WrongAuthorityScope)
    );
    assert!(matches!(
        claim_proposal.check(&scope, Some(test_epoch(2)), Some(&head), &horizon),
        Err(ReminderRefusal::EpochFenced(_))
    ));
    let other_head =
        OwnedReminderHead::scheduled(other_key, test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("other head");
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(1)), Some(&other_head), &horizon),
        Err(ReminderRefusal::WrongReminder)
    );
    let wrong_horizon =
        OwnedReminderHorizon::new(other_scope, test_gen(2), None).expect("other horizon");
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(1)), Some(&head), &wrong_horizon),
        Err(ReminderRefusal::WrongCommandScope)
    );
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(1)), None, &horizon),
        Err(ReminderRefusal::Absent)
    );
    let bumped_gen_head =
        OwnedReminderHead::scheduled(key, test_rem_gen(2), ReminderSchedule::Once { due })
            .expect("bumped head");
    assert_eq!(
        claim_proposal.check(
            &scope,
            Some(test_epoch(1)),
            Some(&bumped_gen_head),
            &horizon
        ),
        Err(ReminderRefusal::SupersededWrite)
    );
    let expired_horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(3), Some(test_gen(2)))
        .expect("expired horizon");
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(1)), Some(&head), &expired_horizon),
        Err(ReminderRefusal::ProposedGenerationIneligible {
            offered: test_gen(2),
            reason: IneligibleCommandGeneration::Expired {
                through: test_gen(2),
            },
        })
    );
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(1)), Some(&head), &horizon),
        Ok(())
    );
}

#[test]
fn consumption_proposal_matches_layer_2a_check_precedence() {
    let scope = test_scope(b"entity-consume-check");
    let other_scope = test_scope(b"entity-other");
    let key = test_key(&scope, b"r1");
    let due = PersistentTimestamp::from_unix_millis(100);
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");
    let original_bytes = canonical_reminder_command_bytes(&key, test_rem_gen(1), 0, due, b"body");
    let pending = ReminderPending::new(0, 0, test_gen(2), test_epoch(1));
    let claimed_head = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(pending, original_bytes)),
    )
    .expect("valid claimed head");
    let claimed_view = claimed_head.as_head();
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(1));
    let dispatch_decision = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(1))),
            &claimed_view,
            due,
            &window,
        )
        .expect("poll dispatches committed claim");
    let ReminderDecision::Dispatch { delivery, original } = dispatch_decision else {
        panic!("expected ReminderDecision::Dispatch");
    };
    let dedup_key = delivery.token().deduplication_key();
    let fence = window
        .classify_scoped::<()>(
            &dedup_key,
            original,
            DeduplicationLookup::Missing(dedup_key),
        )
        .expect("fresh fence");
    let consumption = machine
        .consume(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(1))),
            ReminderLookup::Loaded(claimed_view),
            &delivery,
            &fence,
        )
        .expect("valid consumption");
    let consumption_proposal = ReminderConsumptionProposal::from_consumption(consumption);

    assert_eq!(
        consumption_proposal.check(&other_scope, Some(test_epoch(1)), Some(&claimed_head)),
        Err(ReminderRefusal::WrongAuthorityScope)
    );
    assert!(matches!(
        consumption_proposal.check(&scope, Some(test_epoch(2)), Some(&claimed_head)),
        Err(ReminderRefusal::EpochFenced(_))
    ));
    assert_eq!(
        consumption_proposal.check(&scope, Some(test_epoch(1)), None),
        Err(ReminderRefusal::Absent)
    );
    let conflicting_head = OwnedReminderHead::restore(
        key,
        test_rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            pending,
            b"tampered-bytes".as_slice(),
        )),
    )
    .expect("valid conflicting claimed head");
    assert_eq!(
        consumption_proposal.check(&scope, Some(test_epoch(1)), Some(&conflicting_head)),
        Err(ReminderRefusal::ConflictingCommandBytes)
    );
    assert_eq!(
        consumption_proposal.check(&scope, Some(test_epoch(1)), Some(&claimed_head)),
        Ok(())
    );
}

#[test]
fn claim_proposal_matches_layer_2a_multi_fault_precedence_and_unissued() {
    let scope = test_scope(b"parity-multi");
    let other_scope = test_scope(b"parity-other");
    let key = test_key(&scope, b"r1");
    let other_key = test_key(&scope, b"r2");
    let due = PersistentTimestamp::from_unix_millis(100);
    let head =
        OwnedReminderHead::scheduled(key.clone(), test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("valid head");
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");

    let head_view = head.as_head();
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(2));
    let ReminderDecision::Write(update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &head_view,
            due,
            &window,
        )
        .expect("first poll produces write")
    else {
        panic!("expected ReminderDecision::Write");
    };
    let claim_proposal = ReminderClaimProposal::from_update(update, b"body");

    let ReminderDecision::Write(layer2a_update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &head_view,
            due,
            &window,
        )
        .expect("second poll produces identical write")
    else {
        panic!("expected ReminderDecision::Write");
    };

    // Multi-fault: WrongCommandScope beats Absent.
    let wrong_horizon =
        OwnedReminderHorizon::new(other_scope, test_gen(2), None).expect("wrong horizon");
    let l2a_scope_vs_absent = layer2a_update.check(
        ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
        ReminderLookup::Missing(key.as_key()),
        &wrong_horizon.as_window(),
    );
    assert_eq!(l2a_scope_vs_absent, Err(ReminderRefusal::WrongCommandScope));
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(2)), None, &wrong_horizon),
        l2a_scope_vs_absent
    );

    // Multi-fault: WrongReminder beats WrongCommandScope.
    let other_head =
        OwnedReminderHead::scheduled(other_key, test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("other head");
    let l2a_rem_vs_scope = layer2a_update.check(
        ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
        ReminderLookup::Loaded(other_head.as_head()),
        &wrong_horizon.as_window(),
    );
    assert_eq!(l2a_rem_vs_scope, Err(ReminderRefusal::WrongReminder));
    assert_eq!(
        claim_proposal.check(
            &scope,
            Some(test_epoch(2)),
            Some(&other_head),
            &wrong_horizon
        ),
        l2a_rem_vs_scope
    );
}

#[test]
fn claim_proposal_matches_layer_2a_future_owner_and_unissued() {
    let scope = test_scope(b"parity-future");
    let key = test_key(&scope, b"r1");
    let due = PersistentTimestamp::from_unix_millis(100);
    let head =
        OwnedReminderHead::scheduled(key.clone(), test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("valid head");
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");
    let head_view = head.as_head();
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(2));
    let ReminderDecision::Write(update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &head_view,
            due,
            &window,
        )
        .expect("poll produces write")
    else {
        panic!("expected ReminderDecision::Write");
    };
    let claim_proposal = ReminderClaimProposal::from_update(update, b"body");
    let ReminderDecision::Write(layer2a_update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &head_view,
            due,
            &window,
        )
        .expect("identical write")
    else {
        panic!("expected ReminderDecision::Write");
    };

    // Multi-fault: ClaimFromFutureOwner beats SupersededWrite (bumped generation + future claim epoch).
    let future_claimed_bumped = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(9),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(0, 0, test_gen(2), test_epoch(5)),
            b"future".as_slice(),
        )),
    )
    .expect("valid future-owner head");
    let l2a_future = layer2a_update.check(
        ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
        ReminderLookup::Loaded(future_claimed_bumped.as_head()),
        &window,
    );
    assert_eq!(
        l2a_future,
        Err(ReminderRefusal::ClaimFromFutureOwner {
            claim_epoch: test_epoch(5),
        })
    );
    assert_eq!(
        claim_proposal.check(
            &scope,
            Some(test_epoch(2)),
            Some(&future_claimed_bumped),
            &horizon
        ),
        l2a_future
    );

    // Unissued command generation refusal on First claim.
    let unissued_horizon =
        OwnedReminderHorizon::new(scope.clone(), test_gen(1), None).expect("unissued horizon");
    let l2a_unissued = layer2a_update.check(
        ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
        ReminderLookup::Loaded(head_view),
        &unissued_horizon.as_window(),
    );
    assert_eq!(
        l2a_unissued,
        Err(ReminderRefusal::ProposedGenerationIneligible {
            offered: test_gen(2),
            reason: IneligibleCommandGeneration::Unissued {
                issued_through: test_gen(1),
            },
        })
    );
    assert_eq!(
        claim_proposal.check(&scope, Some(test_epoch(2)), Some(&head), &unissued_horizon),
        l2a_unissued
    );
}

#[test]
fn adopt_and_consumption_proposals_match_layer_2a_retention_and_precedence() {
    let scope = test_scope(b"parity-adopt");
    let key = test_key(&scope, b"r1");
    let due = PersistentTimestamp::from_unix_millis(100);
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(2));

    let prior_pending = ReminderPending::new(0, 0, test_gen(2), test_epoch(1));
    let prior_original = canonical_reminder_command_bytes(&key, test_rem_gen(1), 0, due, b"body");
    let prior_claimed = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            prior_pending,
            prior_original.clone(),
        )),
    )
    .expect("valid prior claimed head");
    let prior_view = prior_claimed.as_head();
    let ReminderDecision::Write(adopt_update) = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &prior_view,
            due,
            &window,
        )
        .expect("adopt poll produces write")
    else {
        panic!("expected Adopt write");
    };
    let adopt_proposal = ReminderClaimProposal::from_update(adopt_update, b"unused");
    let tampered_prior = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            prior_pending,
            b"tampered".as_slice(),
        )),
    )
    .expect("valid tampered prior head");
    assert_eq!(
        adopt_proposal.check(&scope, Some(test_epoch(2)), Some(&tampered_prior), &horizon),
        Err(ReminderRefusal::ConflictingCommandBytes)
    );
    let expired_horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(3), Some(test_gen(2)))
        .expect("expired horizon");
    assert_eq!(
        adopt_proposal.check(
            &scope,
            Some(test_epoch(2)),
            Some(&prior_claimed),
            &expired_horizon
        ),
        Err(ReminderRefusal::ClaimRetentionInconsistent {
            pending: prior_pending,
            reason: IneligibleCommandGeneration::Expired {
                through: test_gen(2),
            },
        })
    );
    let unissued_horizon =
        OwnedReminderHorizon::new(scope.clone(), test_gen(1), None).expect("unissued horizon");
    assert_eq!(
        adopt_proposal.check(
            &scope,
            Some(test_epoch(2)),
            Some(&prior_claimed),
            &unissued_horizon
        ),
        Err(ReminderRefusal::ClaimRetentionInconsistent {
            pending: prior_pending,
            reason: IneligibleCommandGeneration::Unissued {
                issued_through: test_gen(1),
            },
        })
    );
}

#[test]
fn consumption_proposal_matches_layer_2a_wrong_reminder_future_owner_and_superseded() {
    let scope = test_scope(b"parity-consume");
    let key = test_key(&scope, b"r1");
    let other_key = test_key(&scope, b"r2");
    let due = PersistentTimestamp::from_unix_millis(100);
    let horizon = OwnedReminderHorizon::new(scope.clone(), test_gen(2), Some(test_gen(1)))
        .expect("valid horizon");
    let window = horizon.as_window();
    let machine = ReminderScheduleMachine::new(key.as_key(), test_epoch(2));
    let prior_original = canonical_reminder_command_bytes(&key, test_rem_gen(1), 0, due, b"body");

    // Consumption proposal: WrongReminder, ClaimFromFutureOwner ahead of SupersededWrite, and SupersededWrite.
    let e2_pending = ReminderPending::new(0, 0, test_gen(2), test_epoch(2));
    let e2_claimed = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(1),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(e2_pending, prior_original)),
    )
    .expect("valid epoch 2 claimed head");
    let e2_view = e2_claimed.as_head();
    let ReminderDecision::Dispatch { delivery, original } = machine
        .poll(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            &e2_view,
            due,
            &window,
        )
        .expect("dispatch decision")
    else {
        panic!("expected Dispatch");
    };
    let dedup_key = delivery.token().deduplication_key();
    let fence = window
        .classify_scoped::<()>(
            &dedup_key,
            original,
            DeduplicationLookup::Missing(dedup_key),
        )
        .expect("fresh fence");
    let consumption = machine
        .consume(
            ReminderAuthority::new(scope.as_scope(), Some(test_epoch(2))),
            ReminderLookup::Loaded(e2_view),
            &delivery,
            &fence,
        )
        .expect("valid consumption");
    let consume_proposal = ReminderConsumptionProposal::from_consumption(consumption);
    let other_head =
        OwnedReminderHead::scheduled(other_key, test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("other head");
    let future_bumped = OwnedReminderHead::restore(
        key.clone(),
        test_rem_gen(9),
        ReminderSchedule::Once { due },
        OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
            ReminderPending::new(0, 0, test_gen(2), test_epoch(5)),
            b"future".as_slice(),
        )),
    )
    .expect("future bumped head");
    let waiting_head =
        OwnedReminderHead::scheduled(key, test_rem_gen(1), ReminderSchedule::Once { due })
            .expect("waiting head");
    assert_eq!(
        consume_proposal.check(&scope, Some(test_epoch(2)), Some(&other_head)),
        Err(ReminderRefusal::WrongReminder)
    );
    assert_eq!(
        consume_proposal.check(&scope, Some(test_epoch(2)), Some(&future_bumped)),
        Err(ReminderRefusal::ClaimFromFutureOwner {
            claim_epoch: test_epoch(5),
        })
    );
    assert_eq!(
        consume_proposal.check(&scope, Some(test_epoch(2)), Some(&waiting_head)),
        Err(ReminderRefusal::SupersededWrite)
    );
}

struct MidBatchFenceStore {
    scope: OwnedStreamScope,
    fenced_on_claim: AtomicBool,
}

impl ReminderPort for MidBatchFenceStore {
    type Error = io::Error;

    fn load_actionable(
        &self,
        scope: &OwnedStreamScope,
        _now: PersistentTimestamp,
        _after: Option<&OwnedReminderKey>,
        _limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableReminders, Self::Error>> + Send {
        let key = test_key(scope, b"due-1");
        let head = OwnedReminderHead::scheduled(
            key.clone(),
            test_rem_gen(1),
            ReminderSchedule::Once {
                due: PersistentTimestamp::from_unix_millis(50),
            },
        )
        .expect("valid head");
        let record = ReminderRecord::new(head, b"payload".as_slice());
        let horizon =
            OwnedReminderHorizon::new(scope.clone(), test_gen(1), None).expect("valid horizon");
        ready(Ok(ActionableReminders::new(
            Some(test_epoch(1)),
            Some(horizon),
            vec![record],
            None,
            Some(key),
        )))
    }

    fn load_record(
        &self,
        _key: &OwnedReminderKey,
    ) -> impl Future<Output = Result<ReminderSnapshot, Self::Error>> + Send {
        ready(Ok(ReminderSnapshot::new(Some(test_epoch(2)), None, None)))
    }

    fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        self.fenced_on_claim.store(true, AtomicOrdering::Release);
        match proposal.epoch().check(Some(test_epoch(2))) {
            Ok(()) => ready(Ok(ReminderCommit::Applied)),
            Err(mismatch) => ready(Ok(ReminderCommit::Refused(ReminderRefusal::EpochFenced(
                mismatch,
            )))),
        }
    }

    fn commit_consumption(
        &self,
        _proposal: &ReminderConsumptionProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        ready(Ok(ReminderCommit::Applied))
    }
}

struct ConsumingDelivery;

impl ReminderDeliveryPort for ConsumingDelivery {
    type Error = io::Error;

    fn deliver(
        &self,
        _dispatch: &ReminderDispatch,
    ) -> impl Future<Output = Result<ReminderDeliveryOutcome, Self::Error>> + Send {
        ready(Ok(ReminderDeliveryOutcome::Consumed))
    }
}

#[tokio::test]
async fn mid_batch_fence_prunes_stale_cursor_and_preserves_newer_epoch_cursor_and_guard() {
    let scope = test_scope(b"whitebox-fence");
    let store = Arc::new(MidBatchFenceStore {
        scope: scope.clone(),
        fenced_on_claim: AtomicBool::new(false),
    });
    let dispatcher = ReminderDispatcher::new(
        Arc::clone(&store),
        Arc::new(ConsumingDelivery),
        ReminderDispatcherConfig::standard(),
    );

    // Pre-verify pure predicate edge cases.
    assert!(is_stale_on_fence(
        test_epoch(1),
        test_epoch(1),
        Some(test_epoch(2))
    ));
    assert!(!is_stale_on_fence(
        test_epoch(2),
        test_epoch(1),
        Some(test_epoch(2))
    ));
    assert!(is_stale_on_fence(test_epoch(1), test_epoch(1), None));
    assert!(!is_stale_on_fence(test_epoch(2), test_epoch(1), None));

    let report = dispatcher
        .drain_scope(
            &store.scope,
            test_epoch(1),
            PersistentTimestamp::from_unix_millis(100),
        )
        .await
        .expect("mid-batch fence returns report");
    assert!(store.fenced_on_claim.load(AtomicOrdering::Acquire));
    assert_eq!(report.fenced, 1);
    assert_eq!(report.fenced_by, Some(Some(test_epoch(2))));
    {
        let cursors = dispatcher.cursors.lock();
        assert_eq!(cursors.get(&scope), None);
    }

    // Newer epoch cursor survives a stale epoch fence.
    let live_key = test_key(&scope, b"live-epoch-2");
    {
        let mut cursors = dispatcher.cursors.lock();
        cursors.insert(
            scope.clone(),
            ScopeCursor {
                epoch: test_epoch(2),
                key: live_key.clone(),
            },
        );
    }
    dispatcher.clear_scope_on_fence(&scope, test_epoch(1), Some(test_epoch(2)));
    {
        let cursors = dispatcher.cursors.lock();
        assert_eq!(
            cursors.get(&scope),
            Some(&ScopeCursor {
                epoch: test_epoch(2),
                key: live_key.clone(),
            })
        );
    }

    // ActiveGuard: same/older epoch skips; newer epoch overwrites; dropping older guard preserves newer epoch.
    let guard_e1 = dispatcher
        .try_reserve(&live_key, test_epoch(1))
        .expect("reserve epoch 1");
    assert!(dispatcher.try_reserve(&live_key, test_epoch(1)).is_none());
    let guard_e2 = dispatcher
        .try_reserve(&live_key, test_epoch(2))
        .expect("epoch 2 supersedes epoch 1 active guard");
    drop(guard_e1);
    {
        let active = dispatcher.active.lock();
        assert_eq!(active.get(&live_key), Some(&test_epoch(2)));
    }
    drop(guard_e2);
    {
        let active = dispatcher.active.lock();
        assert_eq!(active.get(&live_key), None);
    }
}

#[cfg(feature = "durable")]
#[derive(Debug)]
struct FiredReminderCommand {
    token: OwnedReminderToken,
    payload: Vec<u8>,
    ack: oneshot::Sender<()>,
}

#[cfg(feature = "durable")]
struct RecordedReminder {
    entity_id: String,
    token: OwnedReminderToken,
    payload: Vec<u8>,
}

#[cfg(feature = "durable")]
struct ReminderActor {
    entity_id: String,
    recorded: Arc<Mutex<Vec<RecordedReminder>>>,
}

#[cfg(feature = "durable")]
#[crate::actor]
impl ReminderActor {
    fn receive(&mut self, _from: MailAddr, command: FiredReminderCommand) -> BehaviorActed<Self> {
        self.recorded.lock().push(RecordedReminder {
            entity_id: self.entity_id.clone(),
            token: command.token,
            payload: command.payload,
        });
        let _ignored = command.ack.send(());
        Ok(Actions::cont())
    }
}

#[cfg(feature = "durable")]
struct ReminderEntities {
    activations: Arc<Mutex<Vec<String>>>,
    recorded: Arc<Mutex<Vec<RecordedReminder>>>,
    retired_count: watch::Sender<usize>,
}

#[cfg(feature = "durable")]
impl EntityDefinition for ReminderEntities {
    type Id = String;
    type Behavior = StopOnShutdown<ReminderActor>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "EntityDefinition hydration is async at the port boundary"
    )]
    async fn hydrate(&self, id: EntityId<Self::Id>) -> Result<Self::Behavior, Never> {
        let entity_id = id.into_inner();
        self.activations.lock().push(entity_id.clone());
        Ok(ReminderActor {
            entity_id,
            recorded: Arc::clone(&self.recorded),
        }
        .stop_on_shutdown())
    }

    fn retired(
        &self,
        _id: &EntityId<Self::Id>,
        _activation: crate::entity::ActivationId,
        _joined: Result<(), tokio::task::JoinError>,
        _report: crate::ActorRetirementReport,
    ) {
        self.retired_count.send_modify(|count| {
            *count = count.saturating_add(1);
        });
    }
}

#[cfg(feature = "durable")]
struct SingleReminderState {
    epoch: HostingEpoch,
    horizon: OwnedReminderHorizon,
    record: Option<ReminderRecord>,
}

#[cfg(feature = "durable")]
struct SingleReminderStore {
    state: Mutex<SingleReminderState>,
}

#[cfg(feature = "durable")]
impl ReminderPort for SingleReminderStore {
    type Error = io::Error;

    fn load_actionable(
        &self,
        _scope: &OwnedStreamScope,
        _now: PersistentTimestamp,
        _after: Option<&OwnedReminderKey>,
        _limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableReminders, Self::Error>> + Send {
        let state = self.state.lock();
        let records = match &state.record {
            Some(record)
                if !matches!(
                    record.head().progress(),
                    OwnedReminderProgress::Cursor(ReminderCursor::Complete { .. })
                ) =>
            {
                vec![record.clone()]
            }
            _ => Vec::new(),
        };
        ready(Ok(ActionableReminders::new(
            Some(state.epoch),
            Some(state.horizon.clone()),
            records,
            None,
            None,
        )))
    }

    fn load_record(
        &self,
        _key: &OwnedReminderKey,
    ) -> impl Future<Output = Result<ReminderSnapshot, Self::Error>> + Send {
        let state = self.state.lock();
        ready(Ok(ReminderSnapshot::new(
            Some(state.epoch),
            Some(state.horizon.clone()),
            state.record.clone(),
        )))
    }

    fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        let mut state = self.state.lock();
        let epoch = state.epoch;
        let horizon = state.horizon.clone();
        let current = state.record.as_ref().map(ReminderRecord::head);
        if let Err(refusal) = proposal.check(proposal.key().scope(), Some(epoch), current, &horizon)
        {
            return ready(Ok(ReminderCommit::Refused(refusal)));
        }
        let Some(existing) = state.record.take() else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let claimed = OwnedReminderHead::restore(
            existing.head().key().clone(),
            existing.head().generation(),
            existing.head().schedule(),
            OwnedReminderProgress::Claimed(OwnedReminderClaim::new(
                proposal.pending(),
                proposal.next().original(),
            )),
        )
        .expect("valid claimed head");
        state.record = Some(ReminderRecord::new(claimed, existing.payload()));
        ready(Ok(ReminderCommit::Applied))
    }

    fn commit_consumption(
        &self,
        proposal: &ReminderConsumptionProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        let mut state = self.state.lock();
        let epoch = state.epoch;
        let current = state.record.as_ref().map(ReminderRecord::head);
        if let Err(refusal) = proposal.check(proposal.key().scope(), Some(epoch), current) {
            return ready(Ok(ReminderCommit::Refused(refusal)));
        }
        let Some(existing) = state.record.take() else {
            return ready(Ok(ReminderCommit::Refused(ReminderRefusal::Absent)));
        };
        let advanced = OwnedReminderHead::restore(
            existing.head().key().clone(),
            existing.head().generation(),
            existing.head().schedule(),
            OwnedReminderProgress::Cursor(proposal.next()),
        )
        .expect("valid cursor head");
        state.record = Some(ReminderRecord::new(advanced, existing.payload()));
        ready(Ok(ReminderCommit::Applied))
    }
}

#[cfg(feature = "durable")]
struct EntitiesDelivery {
    entities: Entities<ReminderEntities>,
    origin: MailAddr,
}

#[cfg(feature = "durable")]
impl ReminderDeliveryPort for EntitiesDelivery {
    type Error = io::Error;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, Self::Error> {
        let entity_id = String::from_utf8(dispatch.scope().entity_id().to_vec())
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        let (ack_tx, ack_rx) = oneshot::channel();
        let command = FiredReminderCommand {
            token: dispatch.token().clone(),
            payload: dispatch.payload().to_vec(),
            ack: ack_tx,
        };
        let entity_ref = self.entities.entity(entity_id);
        entity_ref
            .admit_from(self.origin, command)
            .await
            .map_err(|err| io::Error::other(format!("admit_from failed: {err:?}")))?;
        ack_rx
            .await
            .map_err(|err| io::Error::other(format!("entity ack channel closed: {err}")))?;
        Ok(ReminderDeliveryOutcome::Consumed)
    }
}

#[cfg(feature = "durable")]
#[tokio::test]
async fn reminder_dispatcher_rehydrates_passivated_entities_family_and_delivers_token() {
    let activations = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let (retired_tx, mut retired_rx) = watch::channel(0_usize);
    let allocations = ApplicationAddresses::new();
    let origin = allocations.allocate().expect("allocate test origin addr");
    let spaces = Arc::new(AppSpaces::default());
    let host = EntityHost {
        allocations,
        executor: RuntimeHandle::current(),
        mailbox_capacity: MailboxCapacity::default(),
        identity: None,
    };
    let installed = InstalledEntityFamily::install(
        ReminderEntities {
            activations: Arc::clone(&activations),
            recorded: Arc::clone(&recorded),
            retired_count: retired_tx,
        },
        DirectoryConfig::default(),
        EntityCapacity::standard(),
        spaces,
        &host,
    );
    let entities = installed.entities();
    let entity_id = String::from("invoice-42");

    // 1. Activate entity once, then passivate it before the reminder becomes due.
    let (warm_tx, warm_rx) = oneshot::channel();
    let warm_scope = test_scope(entity_id.as_bytes());
    let warm_key = test_key(&warm_scope, b"warm");
    entities
        .entity(entity_id.clone())
        .admit_from(
            origin,
            FiredReminderCommand {
                token: OwnedReminderToken::new(warm_key, test_rem_gen(1), 0, test_gen(1)),
                payload: b"warmup".to_vec(),
                ack: warm_tx,
            },
        )
        .await
        .expect("warmup admit succeeds");
    warm_rx.await.expect("warmup turn executes");
    assert_eq!(activations.lock().len(), 1);

    assert_eq!(entities.passivate(&entity_id), Passivation::Begun);
    retired_rx
        .wait_for(|count| *count >= 1)
        .await
        .expect("passivated entity retires deterministically");

    // 2. Schedule a due reminder and drain through ReminderDispatcher into Entities<D>.
    let due = PersistentTimestamp::from_unix_millis(2_000);
    let rem_key = test_key(&warm_scope, b"collect-invoice");
    let head = OwnedReminderHead::scheduled(
        rem_key.clone(),
        test_rem_gen(2),
        ReminderSchedule::Once { due },
    )
    .expect("valid reminder head");
    let store = Arc::new(SingleReminderStore {
        state: Mutex::new(SingleReminderState {
            epoch: test_epoch(1),
            horizon: OwnedReminderHorizon::new(warm_scope.clone(), test_gen(3), None)
                .expect("valid horizon"),
            record: Some(ReminderRecord::new(head, b"charge-42".as_slice())),
        }),
    });
    let delivery = Arc::new(EntitiesDelivery {
        entities: entities.clone(),
        origin,
    });
    let dispatcher = ReminderDispatcher::standard(Arc::clone(&store), delivery);

    let report = dispatcher
        .drain_scope(&warm_scope, test_epoch(1), due)
        .await
        .expect("drain_scope succeeds");
    assert_eq!(report.claimed, 1);
    assert_eq!(report.consumed, 1);
    assert!(report.failures.is_empty());

    assert_eq!(activations.lock().len(), 2);
    {
        let log = recorded.lock();
        assert_eq!(log.len(), 2);
        assert_eq!(log[1].entity_id, entity_id);
        assert_eq!(log[1].token.key(), &rem_key);
        assert_eq!(log[1].token.generation(), test_rem_gen(2));
        assert_eq!(log[1].token.sequence(), 0);
        assert_eq!(log[1].token.command_generation(), test_gen(3));
        assert_eq!(log[1].payload, b"charge-42");
    }
    {
        let final_state = store.state.lock();
        let final_record = final_state.record.as_ref().expect("record preserved");
        assert_eq!(
            final_record.head().progress(),
            &OwnedReminderProgress::Cursor(ReminderCursor::Complete { last: 0 })
        );
    }

    let retired = installed.retire().await;
    assert!(retired.disposal_failure().is_none());
}
