use std::num::{NonZeroU64, NonZeroU128};

use bombay_domain_durable::{
    CommandGeneration, CommandId, DeduplicationKey,
    ExternalEffectContract::{Idempotent, Reconciled},
    HostingEpoch, OutboxAuthority as Authority, OutboxClaim as Claim, OutboxDecision as Decision,
    OutboxDeliveryToken as Token, OutboxEvent as Event, OutboxHead as Head, OutboxIntent as Intent,
    OutboxProgress as Progress, OutboxQuarantine as Quarantine, OutboxRefusal as Refusal,
    OutboxRelayMachine as Relay, OutboxRoute as Route, OutboxStamp as Stamp, OutboxTime as Time,
    OutboxUpdate as Update,
    PoisonDisposition::{DeadLetter, Quarantine as QuarantinePoison, RetryAfter},
    PriorPublication::{NoUnresolvedAttempt as Clear, Unresolved},
    PublicationAck,
    PublicationConfirmation::{ExternalEffectConfirmed, RecipientCommitted, TransportAccepted},
    PublicationObservation::{self, Confirmed, Refused, Unknown},
    PublicationRefusal::{Attempt, RecordedRejection, Token as WholeToken},
    ReconciliationObservation, StreamScope, UncertainPublication,
};

const ORIGIN: StreamScope<'static> = StreamScope::new("source", "order", b"one");
const RECIPIENT: StreamScope<'static> = StreamScope::new("dest", "stock", b"tea");
const PAYLOAD: &[u8] = b"reserve two";
const EPOCH: HostingEpoch = HostingEpoch::new(NonZeroU64::MIN);
const NEXT_EPOCH: HostingEpoch = HostingEpoch::new(NonZeroU64::MIN.saturating_add(1));
const DUE: Time = Time::from_unix_millis(10);
const NOW: Event<'static> = Event::Claim { now: DUE };
const ORIGIN_KEY: DeduplicationKey<'static> = DeduplicationKey::new(
    ORIGIN,
    CommandId::new(CommandGeneration::new(NonZeroU64::MIN), NonZeroU128::MIN),
);
const TOKEN: Token<'static> = Token::new(ORIGIN_KEY, 0);
const DURABLE: Route<'static> = Route::Durable {
    recipient: RECIPIENT,
    acknowledgement: PublicationAck::RecipientCommitted,
};
const TRANSPORT: Route<'static> = Route::Durable {
    recipient: RECIPIENT,
    acknowledgement: PublicationAck::TransportAccepted,
};
const IDEMPOTENT: Route<'static> = Route::External {
    destination: b"ship",
    contract: Idempotent,
};
const RECONCILED: Route<'static> = Route::External {
    destination: b"ship",
    contract: Reconciled,
};

fn authority(epoch: HostingEpoch) -> Authority<'static> {
    Authority::new(ORIGIN, Some(epoch))
}

fn intent(route: Route<'static>) -> Intent<'static> {
    Intent::new(TOKEN, route, PAYLOAD)
}

fn restored(epoch: HostingEpoch, revision: u64, progress: Progress) -> Head<'static> {
    Head::new(Stamp::new(TOKEN, epoch, revision), progress)
}

fn publish(head: &Head<'static>, observation: PublicationObservation) -> Event<'static> {
    Event::Publication {
        attempt: *head.stamp(),
        observation,
    }
}

fn decide(
    route: Route<'static>,
    epoch: HostingEpoch,
    head: &Head<'_>,
    event: Event<'_>,
) -> Result<Decision<'static>, Refusal> {
    Relay::new(&intent(route), epoch).decide(authority(epoch), head, event)
}

fn claim(decision: Result<Decision<'_>, Refusal>) -> Claim<'_> {
    let decision = decision.expect("valid claim");
    let Decision::Claim(claim) = decision else {
        panic!("a send requires a claim, got {decision:?}");
    };
    claim
}

fn write(decision: Result<Decision<'static>, Refusal>) -> Update<'static> {
    let Decision::Write(write) = decision.expect("valid progress write") else {
        panic!("expected a progress write");
    };
    write
}

fn check_write(
    decision: Result<Decision<'static>, Refusal>,
    head: &Head<'static>,
    epoch: HostingEpoch,
    expected: Progress,
) -> Head<'static> {
    let update = write(decision);
    assert_eq!(*update.expected(), *head.stamp());
    let check = update.check(authority(epoch), head);
    assert_eq!(check, Ok(()));
    let next = *update.next();
    assert_eq!(next, restored(epoch, head.stamp().revision() + 1, expected));
    next
}

#[test]
fn a_claim_can_be_checked_and_persisted_by_borrowing_its_update() {
    fn transfer<Value: Send + Sync + Unpin>() {}
    transfer::<Authority<'_>>();
    transfer::<Claim<'_>>();
    transfer::<Decision<'_>>();
    transfer::<Event<'_>>();
    transfer::<Head<'_>>();
    transfer::<Intent<'_>>();
    transfer::<Progress>();
    transfer::<Refusal>();
    transfer::<Relay<'_, '_>>();
    transfer::<Route<'_>>();
    transfer::<Stamp<'_>>();
    transfer::<Time>();
    transfer::<Token<'_>>();
    transfer::<Update<'_>>();

    let bytes = Vec::from(PAYLOAD);
    let original = Intent::new(TOKEN, DURABLE, &bytes);
    let machine = Relay::new(&original, EPOCH);
    let decision = {
        let decoded_entity = Vec::from(b"one");
        let decoded_scope = StreamScope::new("source", "order", &decoded_entity);
        let decoded_token = Token::new(
            DeduplicationKey::new(decoded_scope, ORIGIN_KEY.command_id()),
            0,
        );
        machine.decide(authority(EPOCH), &Head::ready(decoded_token, EPOCH), NOW)
    };
    let proposal = claim(decision);
    let mut head = Head::ready(TOKEN, EPOCH);
    let update = proposal.update();
    let check = update.check(authority(EPOCH), &head);
    assert_eq!(check, Ok(()));
    head = *update.next();
    assert_eq!(head.progress(), Progress::Publishing(Clear));
    assert_eq!(head.stamp().token(), original.token());
    assert_eq!(head.stamp().epoch(), EPOCH);
    assert_eq!(head.stamp().revision(), 1);
    assert_eq!(original.token().origin(), &ORIGIN_KEY);
    assert_eq!(original.token().ordinal(), 0);
    assert_eq!(original.route(), &DURABLE);
    assert!(std::ptr::eq(original.payload(), bytes.as_slice()));
    assert_eq!(DUE.unix_millis(), 10);
}

#[test]
fn a_claim_fences_scope_token_epoch_and_competing_writes() {
    let head = Head::ready(TOKEN, EPOCH);
    let original = intent(DURABLE);
    let machine = Relay::new(&original, EPOCH);
    let proposal = claim(machine.decide(authority(EPOCH), &head, NOW));
    let update = proposal.update();
    let competing = claim(machine.decide(authority(EPOCH), &head, NOW));
    let replacement = claim(decide(DURABLE, NEXT_EPOCH, &head, NOW));

    let check = update.check(authority(EPOCH), &head);
    assert_eq!(check, Ok(()));
    assert_eq!(*update.expected(), *head.stamp());
    let persisted = *update.next();
    assert_eq!(persisted, restored(EPOCH, 1, Progress::Publishing(Clear)));
    let loser = competing.update().check(authority(EPOCH), &persisted);
    assert_eq!(loser, Err(Refusal::SupersededWrite));

    let other = Head::ready(Token::new(ORIGIN_KEY, 1), EPOCH);
    let invalid = Authority::new(RECIPIENT, None);
    for (given, stored, expected) in [
        (invalid, other, Refusal::WrongAuthorityScope),
        (
            authority(NEXT_EPOCH),
            other,
            Refusal::EpochFenced(EPOCH.check(Some(NEXT_EPOCH)).expect_err("replacement")),
        ),
        (
            Authority::new(ORIGIN, None),
            head,
            Refusal::EpochFenced(EPOCH.check(None).expect_err("unowned")),
        ),
        (authority(EPOCH), other, Refusal::WrongIntent),
    ] {
        let refused = machine.decide(given, &stored, NOW);
        assert_eq!(refused, Err(expected));
        let refused = update.check(given, &stored);
        assert_eq!(refused, machine.decide(given, &stored, NOW).map(drop));
    }
    let future = machine.decide(authority(EPOCH), replacement.update().next(), NOW);
    assert_eq!(
        future,
        Err(Refusal::HeadFromFutureOwner {
            head_epoch: NEXT_EPOCH
        })
    );
    let checked = replacement.update().check(authority(NEXT_EPOCH), &head);
    assert_eq!(checked, Ok(()));
    let outdated = replacement
        .update()
        .check(authority(NEXT_EPOCH), &persisted);
    assert_eq!(outdated, Err(Refusal::SupersededWrite));
    let same_revision_new_epoch = restored(NEXT_EPOCH, 0, Progress::Ready);
    let outdated = replacement
        .update()
        .check(authority(NEXT_EPOCH), &same_revision_new_epoch);
    assert_eq!(outdated, Err(Refusal::SupersededWrite));
}

#[test]
fn the_checkpoint_retains_the_actual_confirmation_allowed_by_its_route() {
    let head = restored(EPOCH, 1, Progress::Publishing(Clear));
    for (route, allowed) in [
        (TRANSPORT, &[TransportAccepted, RecipientCommitted][..]),
        (DURABLE, &[RecipientCommitted][..]),
        (IDEMPOTENT, &[ExternalEffectConfirmed][..]),
        (RECONCILED, &[ExternalEffectConfirmed][..]),
    ] {
        for confirmation in [
            TransportAccepted,
            RecipientCommitted,
            ExternalEffectConfirmed,
        ] {
            let decision = decide(route, EPOCH, &head, publish(&head, Confirmed(confirmation)));
            let progress = Progress::Published(confirmation);
            if allowed.contains(&confirmation) {
                let stored = check_write(decision, &head, EPOCH, progress);
                let replay = decide(route, EPOCH, &stored, NOW);
                assert_eq!(replay, Err(Refusal::WrongPhase { progress }));
            } else {
                let replay = decide(route, EPOCH, &restored(EPOCH, 2, progress), NOW);
                assert_eq!(replay, Err(Refusal::InvalidProgress { progress }));
                if route == DURABLE && confirmation == TransportAccepted {
                    assert_eq!(decision, Ok(Decision::AwaitAcknowledgement));
                } else {
                    assert_eq!(decision, Err(Refusal::UnexpectedConfirmation(confirmation)));
                }
            }
        }
    }
}

#[test]
fn refusal_policy_preserves_what_is_known_about_prior_attempts() {
    for (prior, evidence, retained) in [
        (Clear, Attempt, Clear),
        (Unresolved, Attempt, Unresolved),
        (Unresolved, WholeToken, Clear),
        (Unresolved, RecordedRejection, Clear),
    ] {
        let head = restored(EPOCH, 3, Progress::Publishing(prior));
        let refuse = |disposition| {
            decide(
                DURABLE,
                EPOCH,
                &head,
                publish(
                    &head,
                    Refused {
                        evidence,
                        disposition,
                    },
                ),
            )
        };
        let quarantined = Progress::Quarantined(Quarantine::Poison(retained));
        let stored = check_write(refuse(QuarantinePoison), &head, EPOCH, quarantined);
        assert_eq!(
            decide(DURABLE, EPOCH, &stored, NOW),
            Err(Refusal::WrongPhase {
                progress: quarantined
            })
        );

        let dead_letter = refuse(DeadLetter);
        if retained == Unresolved {
            assert_eq!(dead_letter, Err(Refusal::UnresolvedPriorPublication));
        } else {
            let stored = check_write(dead_letter, &head, EPOCH, Progress::DeadLettered);
            assert_eq!(
                decide(DURABLE, EPOCH, &stored, NOW),
                Err(Refusal::WrongPhase {
                    progress: Progress::DeadLettered
                })
            );
        }
        let retry = refuse(RetryAfter(DUE));
        if evidence == RecordedRejection {
            assert_eq!(retry, Err(Refusal::RecordedRejectionCannotRetry));
        } else {
            let stored = check_write(
                retry,
                &head,
                EPOCH,
                Progress::RetryAt {
                    due: DUE,
                    prior: retained,
                },
            );
            let early = Event::Claim {
                now: Time::from_unix_millis(DUE.unix_millis() - 1),
            };
            assert_eq!(
                decide(DURABLE, EPOCH, &stored, early),
                Ok(Decision::RetryAt(DUE))
            );
            for now in [DUE, Time::from_unix_millis(DUE.unix_millis() + 1)] {
                let attempt = claim(decide(DURABLE, EPOCH, &stored, Event::Claim { now }));
                assert_eq!(
                    *attempt.update().next(),
                    restored(EPOCH, 5, Progress::Publishing(retained))
                );
            }
            let quarantine = decide(DURABLE, EPOCH, &stored, Event::QuarantineRetry);
            if retained == Clear {
                assert_eq!(
                    quarantine,
                    Err(Refusal::WrongPhase {
                        progress: stored.progress()
                    })
                );
            } else {
                let _stored = check_write(
                    quarantine,
                    &stored,
                    EPOCH,
                    Progress::Quarantined(Quarantine::Unresolved),
                );
            }
        }
    }
}

#[test]
fn a_lost_attempt_uses_only_the_route_recovery_contract() {
    let head = restored(EPOCH, 1, Progress::Publishing(Clear));
    for (route, retry, reconcile) in [
        (
            DURABLE,
            Some(Progress::RetryAt {
                due: DUE,
                prior: Unresolved,
            }),
            None,
        ),
        (
            IDEMPOTENT,
            Some(Progress::RetryAt {
                due: DUE,
                prior: Unresolved,
            }),
            None,
        ),
        (RECONCILED, None, Some(Progress::Reconciling)),
    ] {
        for (disposition, expected) in [
            (UncertainPublication::RetryAt(DUE), retry),
            (UncertainPublication::Reconcile, reconcile),
            (
                UncertainPublication::Quarantine,
                Some(Progress::Quarantined(Quarantine::Unresolved)),
            ),
        ] {
            for (epoch, event) in [
                (EPOCH, publish(&head, Unknown(disposition))),
                (
                    EPOCH,
                    Event::Recover {
                        attempt: *head.stamp(),
                        disposition,
                    },
                ),
                (
                    NEXT_EPOCH,
                    Event::Recover {
                        attempt: *head.stamp(),
                        disposition,
                    },
                ),
            ] {
                let transition = decide(route, epoch, &head, event);
                if let Some(expected) = expected {
                    let _stored = check_write(transition, &head, epoch, expected);
                } else {
                    assert_eq!(transition, Err(Refusal::UnavailableRecovery(disposition)));
                }
            }
        }
    }
}

#[test]
fn old_attempts_cannot_advance_a_newer_claim() {
    let publishing = restored(EPOCH, 1, Progress::Publishing(Clear));
    let first = *publishing.stamp();
    let disposition = UncertainPublication::RetryAt(DUE);
    let still_old = decide(
        DURABLE,
        NEXT_EPOCH,
        &publishing,
        publish(&publishing, Confirmed(RecipientCommitted)),
    );
    assert_eq!(still_old, Err(Refusal::StaleAttempt));
    let retry = check_write(
        decide(
            DURABLE,
            NEXT_EPOCH,
            &publishing,
            Event::Recover {
                attempt: first,
                disposition,
            },
        ),
        &publishing,
        NEXT_EPOCH,
        Progress::RetryAt {
            due: DUE,
            prior: Unresolved,
        },
    );
    let next = claim(decide(DURABLE, NEXT_EPOCH, &retry, NOW));
    let publishing = next.update().next();
    for attempt in [
        first,
        Stamp::new(TOKEN, NEXT_EPOCH, 1),
        Stamp::new(TOKEN, EPOCH, 3),
        Stamp::new(Token::new(ORIGIN_KEY, 1), NEXT_EPOCH, 3),
    ] {
        let report = Event::Publication {
            attempt,
            observation: Confirmed(RecipientCommitted),
        };
        assert_eq!(
            decide(DURABLE, NEXT_EPOCH, publishing, report),
            Err(Refusal::StaleAttempt)
        );
        let recover = Event::Recover {
            attempt,
            disposition,
        };
        assert_eq!(
            decide(DURABLE, NEXT_EPOCH, publishing, recover),
            Err(Refusal::StaleAttempt)
        );
    }
    let valid = publish(publishing, Confirmed(RecipientCommitted));
    let _stored = check_write(
        decide(DURABLE, NEXT_EPOCH, publishing, valid),
        publishing,
        NEXT_EPOCH,
        Progress::Published(RecipientCommitted),
    );
}

#[test]
fn reconciliation_takeover_requires_a_current_query() {
    let first_query = restored(EPOCH, 2, Progress::Reconciling);
    let current_query = check_write(
        decide(
            RECONCILED,
            NEXT_EPOCH,
            &first_query,
            Event::TakeReconciliation,
        ),
        &first_query,
        NEXT_EPOCH,
        Progress::Reconciling,
    );
    assert_eq!(
        decide(
            RECONCILED,
            NEXT_EPOCH,
            &current_query,
            Event::TakeReconciliation
        ),
        Ok(Decision::QueryReconciliation)
    );
    let report = |head: &Head<'static>, observation| Event::Reconciliation {
        attempt: *head.stamp(),
        observation,
    };
    for head in [first_query, current_query] {
        let stale = decide(
            RECONCILED,
            NEXT_EPOCH,
            &head,
            report(&first_query, ReconciliationObservation::ConfirmedApplied),
        );
        assert_eq!(stale, Err(Refusal::StaleAttempt));
    }
    let observe = |observation| {
        decide(
            RECONCILED,
            NEXT_EPOCH,
            &current_query,
            report(&current_query, observation),
        )
    };
    assert_eq!(
        observe(ReconciliationObservation::Unknown),
        Ok(Decision::AwaitReconciliation)
    );
    for (observation, progress) in [
        (
            ReconciliationObservation::ConfirmedApplied,
            Progress::Published(ExternalEffectConfirmed),
        ),
        (
            ReconciliationObservation::ProvenNeverApplied { retry_at: DUE },
            Progress::RetryAt {
                due: DUE,
                prior: Clear,
            },
        ),
        (
            ReconciliationObservation::Quarantine,
            Progress::Quarantined(Quarantine::Unresolved),
        ),
    ] {
        let _stored = check_write(observe(observation), &current_query, NEXT_EPOCH, progress);
    }
}

#[test]
fn restoration_validates_phase_revision_and_recovery_contract() {
    for (route, progress, revision) in [
        (DURABLE, Progress::Ready, 1),
        (DURABLE, Progress::Publishing(Clear), 0),
        (DURABLE, Progress::Reconciling, 1),
        (
            DURABLE,
            Progress::Quarantined(Quarantine::RevisionExhausted(Clear)),
            u64::MAX - 1,
        ),
        (RECONCILED, Progress::Publishing(Unresolved), 1),
        (
            RECONCILED,
            Progress::RetryAt {
                due: DUE,
                prior: Unresolved,
            },
            1,
        ),
    ] {
        let stored = restored(EPOCH, revision, progress);
        assert_eq!(
            decide(route, EPOCH, &stored, NOW),
            Err(Refusal::InvalidProgress { progress })
        );
    }
}

#[test]
fn the_last_revision_can_settle_or_quarantine_without_authorizing_more_work() {
    let publishing = restored(EPOCH, u64::MAX - 1, Progress::Publishing(Clear));
    let waiting = restored(
        EPOCH,
        u64::MAX - 1,
        Progress::RetryAt {
            due: DUE,
            prior: Unresolved,
        },
    );
    let reconciling = restored(EPOCH, u64::MAX - 1, Progress::Reconciling);
    let recovery = Event::Recover {
        attempt: *publishing.stamp(),
        disposition: UncertainPublication::RetryAt(DUE),
    };
    let confirm = publish(&publishing, Confirmed(RecipientCommitted));

    for (route, head, event, progress) in [
        (
            DURABLE,
            publishing,
            confirm,
            Progress::Published(RecipientCommitted),
        ),
        (
            DURABLE,
            waiting,
            NOW,
            Progress::Quarantined(Quarantine::RevisionExhausted(Unresolved)),
        ),
        (
            DURABLE,
            publishing,
            recovery,
            Progress::Quarantined(Quarantine::RevisionExhausted(Unresolved)),
        ),
        (
            RECONCILED,
            reconciling,
            Event::TakeReconciliation,
            Progress::Quarantined(Quarantine::RevisionExhausted(Unresolved)),
        ),
    ] {
        // The persisted row belongs to the new owner on takeover. A publication
        // report itself must still be correlated to the current attempt.
        let epoch = if matches!(event, Event::Publication { .. }) {
            EPOCH
        } else {
            NEXT_EPOCH
        };
        let terminal = check_write(decide(route, epoch, &head, event), &head, epoch, progress);
        assert_eq!(terminal.stamp().revision(), u64::MAX);
        assert_eq!(
            decide(route, epoch, &terminal, NOW),
            Err(Refusal::WrongPhase { progress })
        );
    }
    let invalid = restored(EPOCH, u64::MAX, Progress::Publishing(Clear));
    assert_eq!(
        decide(DURABLE, EPOCH, &invalid, NOW),
        Err(Refusal::RevisionExhausted)
    );
    let clear = restored(
        EPOCH,
        u64::MAX - 1,
        Progress::RetryAt {
            due: DUE,
            prior: Clear,
        },
    );
    let _stored = check_write(
        decide(DURABLE, EPOCH, &clear, NOW),
        &clear,
        EPOCH,
        Progress::Quarantined(Quarantine::RevisionExhausted(Clear)),
    );
}

#[path = "outbox/provider.rs"]
mod provider;
#[path = "outbox/recipient.rs"]
mod recipient;
#[path = "outbox/schedule.rs"]
mod schedule;
