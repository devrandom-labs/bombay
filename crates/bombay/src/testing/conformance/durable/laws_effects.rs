//! Durable side-effect conformance laws:
//! `OUT-01`, `OUT-04`, `OUT-05`, and `REM-02`.

use core::num::NonZeroUsize;

use mnesis::Version;
use mnesis_store::StreamKey;
use mnesis_store::inbox::{AuthorityChange, CommandInbox, PolicyInbox};

use crate::durable::{
    Accepted, Decision, DeduplicationStop, EntityError, Handled, HostingEpoch, OutboxDelivery,
    PrepareError, Recorded, Resolution,
};
use crate::ports::outbox::{
    OutboxAuthority, OutboxClaimWrite, OutboxCommit, OutboxDecision, OutboxDraft, OutboxEvent,
    OutboxPort, OutboxProgress, OutboxProgressWrite, OutboxRefusal, OutboxRelayMachine, OutboxTime,
    OwnedDeliveryToken, OwnedOutboxRoute, OwnedStreamScope, PriorPublication, PublicationAck,
    PublicationConfirmation, PublicationObservation,
};
use crate::ports::reminder::{
    OwnedReminderKey, PersistentTimestamp, ReminderDraft, ReminderGeneration, ReminderPort,
    ReminderSchedule,
};

use super::model::{AccountState, Credit, Debit, InsufficientBalance, LedgerAccount, NoOpCommand};
use super::{
    DurableInstance, LawResult, check_invariant, check_outcome_eq, extract_entity_error,
    invariant_violated, map_outbox_error, map_reminder_error, store_failure, unexpected_outcome,
    with_app,
};

const BATCH_LIMIT: NonZeroUsize = const { NonZeroUsize::MIN.saturating_add(7) };

fn durable_draft(recipient: OwnedStreamScope, payload: &[u8]) -> OutboxDraft {
    OutboxDraft::new(
        OwnedOutboxRoute::Durable {
            recipient,
            acknowledgement: PublicationAck::RecipientCommitted,
        },
        payload,
    )
}

// =============================================================================
// OUT-01: Atomic Outbox Intent Persistence With Originating Command
// =============================================================================

struct Out01PhaseOne {
    scope: OwnedStreamScope,
    origin_epoch: HostingEpoch,
}

const OUT01_PAYLOAD_A: &[u8] = b"out-01-intent-a";
const OUT01_PAYLOAD_B: &[u8] = b"out-01-intent-b";

pub(super) async fn verify_out01<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("out-01-origin");
    let recipient_a = OwnedStreamScope::new("local", "", b"out-01-recipient-a".as_slice());
    let recipient_b = OwnedStreamScope::new("local", "", b"out-01-recipient-b".as_slice());

    let phase_one = out01_seed_intents(instance, &entity_id, &recipient_a, &recipient_b).await?;
    out01_verify_reopen(instance, &phase_one, &recipient_a, &recipient_b).await
}

async fn out01_assert_refusals<Instance: DurableInstance>(
    entity: &crate::durable::EntityRef<LedgerAccount, Instance::Backend>,
    outbox: &crate::durable::MnesisOutbox<Instance::Backend>,
    scope: &OwnedStreamScope,
    drafts: &[OutboxDraft],
) -> LawResult<Instance> {
    match entity.handle_with_outbox(NoOpCommand, drafts).await {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Prepare(PrepareError::OutboxRequiresEvents)
            ) => {}
        Err(err) => {
            return Err(extract_entity_error(
                "Err(EntityError::Store(Resolution::Prepare(PrepareError::OutboxRequiresEvents)))",
                err,
            ));
        }
        Ok(ok) => {
            return Err(unexpected_outcome(
                "Err(EntityError::Store(Resolution::Prepare(PrepareError::OutboxRequiresEvents)))",
                ok,
            ));
        }
    }

    let rejected = entity
        .handle_with_outbox(Debit(999), drafts)
        .await
        .map_err(|err| extract_entity_error("OUT-01 rejected Debit(999)", err))?;
    check_outcome_eq(
        &rejected,
        &Decision::Rejected(InsufficientBalance {
            balance: 0,
            requested: 999,
        }),
        "Decision::Rejected",
    )?;
    let before_commit = outbox
        .load_actionable(
            scope,
            OutboxTime::from_unix_millis(1_000),
            None,
            BATCH_LIMIT,
        )
        .await
        .map_err(|err| map_outbox_error("OUT-01 pre-commit load failed", err))?;
    check_invariant(before_commit.records().is_empty(), || {
        String::from("OUT-01 NoOp or rejected command persisted outbox intents")
    })
}

async fn out01_seed_intents<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    recipient_a: &OwnedStreamScope,
    recipient_b: &OwnedStreamScope,
) -> LawResult<Instance, Out01PhaseOne> {
    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let scope = entity.outbox_scope();
        let drafts = [
            durable_draft(recipient_a.clone(), OUT01_PAYLOAD_A),
            durable_draft(recipient_b.clone(), OUT01_PAYLOAD_B),
        ];
        let outbox = app.outbox_for::<LedgerAccount, _>();
        out01_assert_refusals::<Instance>(&entity, &outbox, &scope, &drafts).await?;

        let cmd_id = entity
            .issue_command_id()
            .await
            .map_err(|err| extract_entity_error("OUT-01 issue cmd id", err))?;
        let cmd_payload = b"out-01-credit-50";
        let committed = entity
            .handle_with_id_and_outbox(cmd_id, cmd_payload, Credit(50), &drafts)
            .await
            .map_err(|err| extract_entity_error("OUT-01 commit with outbox", err))?;
        check_outcome_eq(
            &committed,
            &Handled::Decided(Decision::Changed(AccountState {
                balance: 50,
                applied: 1,
            })),
            "Handled::Decided(Decision::Changed(50, 1))",
        )?;
        let origin_epoch = entity
            .hosting_epoch()
            .await
            .map_err(|err| extract_entity_error("OUT-01 hosting epoch", err))?
            .ok_or_else(|| invariant_violated("OUT-01 active writer missing epoch"))?;

        let altered_drafts = [durable_draft(recipient_a.clone(), b"out-01-altered")];
        match entity
            .handle_with_id_and_outbox(cmd_id, cmd_payload, Credit(50), &altered_drafts)
            .await
        {
            Err(EntityError::Store(resolution))
                if matches!(
                    resolution.as_ref(),
                    Resolution::Retention(DeduplicationStop::ConflictingPayload)
                ) => {}
            Err(err) => {
                return Err(extract_entity_error(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    err,
                ));
            }
            Ok(ok) => {
                return Err(unexpected_outcome(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    ok,
                ));
            }
        }

        let retry = entity
            .handle_with_id_and_outbox(cmd_id, cmd_payload, Credit(50), &drafts)
            .await
            .map_err(|err| extract_entity_error("OUT-01 retry identical drafts", err))?;
        check_outcome_eq(
            &retry,
            &Handled::Recorded(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(Version::INITIAL),
            }),
            "Handled::Recorded on identical retry",
        )?;

        Ok(Out01PhaseOne {
            scope,
            origin_epoch,
        })
    })
    .await
}

async fn out01_verify_reopen<Instance: DurableInstance>(
    instance: &Instance,
    phase_one: &Out01PhaseOne,
    recipient_a: &OwnedStreamScope,
    recipient_b: &OwnedStreamScope,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let outbox = app.outbox_for::<LedgerAccount, _>();
        let page = outbox
            .load_actionable(
                &phase_one.scope,
                OutboxTime::from_unix_millis(5_000),
                None,
                BATCH_LIMIT,
            )
            .await
            .map_err(|err| map_outbox_error("OUT-01 post-reopen load failed", err))?;
        let records = page.records();
        check_invariant(records.len() == 2, || {
            format!(
                "OUT-01 expected 2 outbox intents after reopen, observed {}",
                records.len()
            )
        })?;

        let expected_routes = [
            (
                OwnedOutboxRoute::Durable {
                    recipient: recipient_a.clone(),
                    acknowledgement: PublicationAck::RecipientCommitted,
                },
                OUT01_PAYLOAD_A,
            ),
            (
                OwnedOutboxRoute::Durable {
                    recipient: recipient_b.clone(),
                    acknowledgement: PublicationAck::RecipientCommitted,
                },
                OUT01_PAYLOAD_B,
            ),
        ];
        for (record, (expected_route, expected_payload)) in records.iter().zip(expected_routes) {
            check_invariant(record.intent().route() == &expected_route, || {
                format!(
                    "OUT-01 intent route mismatch: expected {expected_route:?}, observed {:?}",
                    record.intent().route()
                )
            })?;
            check_invariant(record.intent().payload() == expected_payload, || {
                String::from("OUT-01 intent payload mismatch after reopen")
            })?;
            check_invariant(
                record.intent().token().origin_scope() == &phase_one.scope,
                || String::from("OUT-01 delivery token origin scope mismatch"),
            )?;
            check_invariant(
                record.head().stamp().epoch() == phase_one.origin_epoch,
                || {
                    format!(
                        "OUT-01 intent origin epoch mismatch: expected {:?}, observed {:?}",
                        phase_one.origin_epoch,
                        record.head().stamp().epoch()
                    )
                },
            )?;
        }
        Ok(())
    })
    .await
}

// =============================================================================
// OUT-04: Crash-Safe Epoch-Fenced Outbox Checkpoints
// =============================================================================

struct Out04Seed {
    scope: OwnedStreamScope,
    origin_epoch: HostingEpoch,
    token_zero: OwnedDeliveryToken,
    token_one: OwnedDeliveryToken,
}

pub(super) async fn verify_out04<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("out-04-origin");
    let stream = StreamKey::from_slice(entity_id.as_bytes());
    let seed = out04_seed_and_claim(instance, &entity_id).await?;
    out04_publish_after_reopen(instance, &seed).await?;
    out04_verify_published_and_fence(instance, &stream, &seed).await
}

async fn out04_seed_and_claim<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
) -> LawResult<Instance, Out04Seed> {
    let recipient_zero = OwnedStreamScope::new("local", "", b"out-04-dest-0".as_slice());
    let recipient_one = OwnedStreamScope::new("local", "", b"out-04-dest-1".as_slice());

    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let scope = entity.outbox_scope();
        let drafts = [
            durable_draft(recipient_zero.clone(), b"out-04-intent-0"),
            durable_draft(recipient_one.clone(), b"out-04-intent-1"),
        ];
        let _ = entity
            .handle_with_outbox(Credit(100), &drafts)
            .await
            .map_err(|err| extract_entity_error("OUT-04 commit 2 intents", err))?;
        let origin_epoch = entity
            .hosting_epoch()
            .await
            .map_err(|err| extract_entity_error("OUT-04 origin epoch", err))?
            .ok_or_else(|| invariant_violated("OUT-04 missing origin epoch"))?;

        let outbox = app.outbox_for::<LedgerAccount, _>();
        let page = outbox
            .load_actionable(&scope, OutboxTime::from_unix_millis(100), None, BATCH_LIMIT)
            .await
            .map_err(|err| map_outbox_error("OUT-04 load initial failed", err))?;
        check_invariant(page.records().len() == 2, || {
            format!(
                "OUT-04 expected 2 initial intents, observed {}",
                page.records().len()
            )
        })?;
        let record_zero = &page.records()[0];
        let token_zero = record_zero.intent().token().clone();
        let token_one = page.records()[1].intent().token().clone();

        let auth = OutboxAuthority::new(scope.as_scope(), Some(origin_epoch));
        let claim_decision =
            OutboxRelayMachine::new(&record_zero.intent().as_intent(), origin_epoch)
                .decide(
                    auth,
                    &record_zero.head().as_head(),
                    OutboxEvent::Claim {
                        now: OutboxTime::from_unix_millis(200),
                    },
                )
                .map_err(|err| {
                    invariant_violated(format!("OUT-04 claim decision failed: {err:?}"))
                })?;
        let OutboxDecision::Claim(claim) = claim_decision else {
            return Err(unexpected_outcome("OutboxDecision::Claim", claim_decision));
        };
        let claim_commit = outbox
            .commit_claim(&OutboxClaimWrite::from_claim(claim, record_zero.attempts()))
            .await
            .map_err(|err| map_outbox_error("OUT-04 commit_claim failed", err))?;
        check_outcome_eq(
            &claim_commit,
            &OutboxCommit::Applied,
            "OutboxCommit::Applied",
        )?;

        Ok(Out04Seed {
            scope,
            origin_epoch,
            token_zero,
            token_one,
        })
    })
    .await
}

async fn out04_publish_after_reopen<Instance: DurableInstance>(
    instance: &Instance,
    seed: &Out04Seed,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let outbox = app.outbox_for::<LedgerAccount, _>();
        let snapshot = outbox
            .load_record(&seed.token_zero)
            .await
            .map_err(|err| map_outbox_error("OUT-04 reload token_0 failed", err))?;
        let record_zero = snapshot
            .record()
            .ok_or_else(|| invariant_violated("OUT-04 token_0 missing after reopen"))?;
        check_outcome_eq(
            &record_zero.head().progress(),
            &OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt),
            "OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt)",
        )?;

        let actionable = outbox
            .load_actionable(
                &seed.scope,
                OutboxTime::from_unix_millis(300),
                None,
                BATCH_LIMIT,
            )
            .await
            .map_err(|err| map_outbox_error("OUT-04 load_actionable after claim failed", err))?;
        let seen_publishing = actionable.records().iter().any(|rec| {
            rec.intent().token() == &seed.token_zero
                && rec.head().progress()
                    == OutboxProgress::Publishing(PriorPublication::NoUnresolvedAttempt)
        });
        check_invariant(seen_publishing, || {
            String::from(
                "OUT-04 load_actionable did not observe Publishing checkpoint after reopen",
            )
        })?;

        let auth = OutboxAuthority::new(seed.scope.as_scope(), Some(seed.origin_epoch));
        let pub_decision =
            OutboxRelayMachine::new(&record_zero.intent().as_intent(), seed.origin_epoch)
                .decide(
                    auth,
                    &record_zero.head().as_head(),
                    OutboxEvent::Publication {
                        attempt: record_zero.head().stamp().as_stamp(),
                        observation: PublicationObservation::Confirmed(
                            PublicationConfirmation::RecipientCommitted,
                        ),
                    },
                )
                .map_err(|err| {
                    invariant_violated(format!("OUT-04 publish decision failed: {err:?}"))
                })?;
        let OutboxDecision::Write(update) = pub_decision else {
            return Err(unexpected_outcome("OutboxDecision::Write", pub_decision));
        };
        let pub_commit = outbox
            .commit_progress(&OutboxProgressWrite::from_update(
                update,
                record_zero.attempts(),
            ))
            .await
            .map_err(|err| map_outbox_error("OUT-04 commit_progress failed", err))?;
        check_outcome_eq(&pub_commit, &OutboxCommit::Applied, "OutboxCommit::Applied")
    })
    .await
}

async fn out04_verify_published_and_fence<Instance: DurableInstance>(
    instance: &Instance,
    stream: &StreamKey,
    seed: &Out04Seed,
) -> LawResult<Instance> {
    with_app(instance, async |app, store| {
        let outbox = app.outbox_for::<LedgerAccount, _>();
        let snap_zero = outbox
            .load_record(&seed.token_zero)
            .await
            .map_err(|err| map_outbox_error("OUT-04 load published failed", err))?;
        let record_zero = snap_zero
            .record()
            .ok_or_else(|| invariant_violated("OUT-04 published token_0 missing"))?;
        check_outcome_eq(
            &record_zero.head().progress(),
            &OutboxProgress::Published(PublicationConfirmation::RecipientCommitted),
            "OutboxProgress::Published(RecipientCommitted)",
        )?;

        let actionable = outbox
            .load_actionable(
                &seed.scope,
                OutboxTime::from_unix_millis(500),
                None,
                BATCH_LIMIT,
            )
            .await
            .map_err(|err| map_outbox_error("OUT-04 load_actionable after publish failed", err))?;
        check_invariant(
            !actionable
                .records()
                .iter()
                .any(|rec| rec.intent().token() == &seed.token_zero),
            || String::from("OUT-04 terminal Published intent still appeared in load_actionable"),
        )?;

        let snap_one = outbox
            .load_record(&seed.token_one)
            .await
            .map_err(|err| map_outbox_error("OUT-04 load token_1 failed", err))?;
        let record_one = snap_one
            .record()
            .ok_or_else(|| invariant_violated("OUT-04 ready token_1 missing"))?;
        let auth = OutboxAuthority::new(seed.scope.as_scope(), Some(seed.origin_epoch));
        let claim_one_decision =
            OutboxRelayMachine::new(&record_one.intent().as_intent(), seed.origin_epoch)
                .decide(
                    auth,
                    &record_one.head().as_head(),
                    OutboxEvent::Claim {
                        now: OutboxTime::from_unix_millis(600),
                    },
                )
                .map_err(|err| {
                    invariant_violated(format!("OUT-04 token_1 claim decision failed: {err:?}"))
                })?;
        let OutboxDecision::Claim(claim_one) = claim_one_decision else {
            return Err(unexpected_outcome(
                "OutboxDecision::Claim",
                claim_one_decision,
            ));
        };
        let stale_claim = OutboxClaimWrite::from_claim(claim_one, record_one.attempts());

        let transferred = store
            .raw()
            .transfer_authority(stream, Some(seed.origin_epoch.get()))
            .await
            .map_err(store_failure)?;
        match transferred {
            AuthorityChange::Advanced(epoch_two) if epoch_two > seed.origin_epoch.get() => {}
            other => {
                return Err(unexpected_outcome(
                    "AuthorityChange::Advanced(epoch_2 > origin_epoch)",
                    other,
                ));
            }
        }

        let fenced = outbox
            .commit_claim(&stale_claim)
            .await
            .map_err(|err| map_outbox_error("OUT-04 stale commit_claim failed", err))?;
        if !matches!(fenced, OutboxCommit::Refused(OutboxRefusal::EpochFenced(_))) {
            return Err(unexpected_outcome(
                "OutboxCommit::Refused(OutboxRefusal::EpochFenced(_))",
                fenced,
            ));
        }
        Ok(())
    })
    .await
}

// =============================================================================
// OUT-05: Transactional Recipient Outbox Deduplication
// =============================================================================

const OUT05_DELIVERY_PAYLOAD: &[u8] = b"out-05-credit-25";

pub(super) async fn verify_out05<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let origin_id = String::from("out-05-origin");
    let recipient_id = String::from("out-05-recipient");
    let token = out05_deliver_warm(instance, &origin_id, &recipient_id).await?;
    out05_verify_reopen(instance, &recipient_id, &token).await
}

async fn out05_deliver_warm<Instance: DurableInstance>(
    instance: &Instance,
    origin_id: &str,
    recipient_id: &str,
) -> LawResult<Instance, OwnedDeliveryToken> {
    with_app(instance, async |app, store| {
        let origin = app.entity::<LedgerAccount, _>(origin_id.to_owned());
        let recipient = app.entity::<LedgerAccount, _>(recipient_id.to_owned());
        let recipient_stream = StreamKey::from_slice(recipient_id.as_bytes());
        let origin_scope = origin.outbox_scope();
        let draft = durable_draft(recipient.outbox_scope(), OUT05_DELIVERY_PAYLOAD);

        let _ = origin
            .handle_with_outbox(Credit(100), &[draft])
            .await
            .map_err(|err| extract_entity_error("OUT-05 origin emit intent", err))?;

        let outbox = app.outbox_for::<LedgerAccount, _>();
        let page = outbox
            .load_actionable(
                &origin_scope,
                OutboxTime::from_unix_millis(100),
                None,
                BATCH_LIMIT,
            )
            .await
            .map_err(|err| map_outbox_error("OUT-05 load token failed", err))?;
        let token = page
            .records()
            .first()
            .ok_or_else(|| invariant_violated("OUT-05 emitted outbox intent missing"))?
            .intent()
            .token()
            .clone();

        let delivery = OutboxDelivery {
            token: &token,
            payload: OUT05_DELIVERY_PAYLOAD,
        };
        let pristine = recipient
            .recover_outbox_delivery(delivery)
            .await
            .map_err(|err| extract_entity_error("OUT-05 pristine recover", err))?;
        check_invariant(pristine.is_none(), || {
            format!("OUT-05 pristine recipient returned Some({pristine:?})")
        })?;
        let pristine_policy = store
            .raw()
            .read_policy(&recipient_stream, None)
            .await
            .map_err(store_failure)?;
        check_invariant(
            pristine_policy.policy.is_none()
                && pristine_policy.epoch.is_none()
                && pristine_policy.head.is_none(),
            || {
                format!(
                    "OUT-05 recover_outbox_delivery mutated pristine recipient stream: policy_present={}, epoch={:?}, head={:?}",
                    pristine_policy.policy.is_some(),
                    pristine_policy.epoch,
                    pristine_policy.head
                )
            },
        )?;

        let expected_state = AccountState {
            balance: 25,
            applied: 1,
        };
        let first = recipient
            .deliver_outbox(delivery, Credit(25))
            .await
            .map_err(|err| extract_entity_error("OUT-05 first delivery", err))?;
        check_outcome_eq(
            &first,
            &Handled::Decided(Decision::Changed(expected_state.clone())),
            "Handled::Decided(Decision::Changed(25, 1))",
        )?;

        let warm_dup = recipient
            .deliver_outbox(delivery, Credit(25))
            .await
            .map_err(|err| extract_entity_error("OUT-05 warm duplicate delivery", err))?;
        check_outcome_eq(
            &warm_dup,
            &Handled::Recorded(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(Version::INITIAL),
            }),
            "Handled::Recorded on warm duplicate",
        )?;
        let warm_state = recipient
            .state()
            .await
            .map_err(|err| extract_entity_error("OUT-05 warm state after dup", err))?;
        check_invariant(warm_state == expected_state, || {
            format!("OUT-05 warm duplicate re-applied: {warm_state:?}")
        })?;
        Ok(token)
    })
    .await
}

async fn out05_verify_reopen<Instance: DurableInstance>(
    instance: &Instance,
    recipient_id: &str,
    token: &OwnedDeliveryToken,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let recipient = app.entity::<LedgerAccount, _>(recipient_id.to_owned());
        let delivery = OutboxDelivery {
            token,
            payload: OUT05_DELIVERY_PAYLOAD,
        };
        let cold_dup = recipient
            .deliver_outbox(delivery, Credit(25))
            .await
            .map_err(|err| extract_entity_error("OUT-05 cold duplicate delivery", err))?;
        check_outcome_eq(
            &cold_dup,
            &Handled::Recorded(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(Version::INITIAL),
            }),
            "Handled::Recorded on cold duplicate after reopen",
        )?;

        let altered = OutboxDelivery {
            token,
            payload: b"out-05-tampered-payload",
        };
        match recipient.deliver_outbox(altered, Credit(25)).await {
            Err(EntityError::Store(resolution))
                if matches!(
                    resolution.as_ref(),
                    Resolution::Retention(DeduplicationStop::ConflictingPayload)
                ) => {}
            Err(err) => {
                return Err(extract_entity_error(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    err,
                ));
            }
            Ok(ok) => {
                return Err(unexpected_outcome(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    ok,
                ));
            }
        }

        let final_state = recipient
            .state()
            .await
            .map_err(|err| extract_entity_error("OUT-05 final state", err))?;
        check_invariant(
            final_state == (AccountState { balance: 25, applied: 1 }),
            || {
                format!(
                    "OUT-05 recipient applied count mutated: expected (25, 1), observed {final_state:?}"
                )
            },
        )
    })
    .await
}

// =============================================================================
// REM-02: Atomic Reminder Upsert/Cancel Persistence
// =============================================================================

struct Rem02PhaseOne {
    scope: OwnedStreamScope,
    key: OwnedReminderKey,
    generation: ReminderGeneration,
}

const REM02_ID: &[u8] = b"rem-02-billing-tick";
const REM02_BODY: &[u8] = b"rem-02-payload";

pub(super) async fn verify_rem02<Instance: DurableInstance>(
    instance: &Instance,
) -> LawResult<Instance> {
    let entity_id = String::from("rem-02-account");
    let due_time = PersistentTimestamp::from_unix_millis(2_500);
    let schedule = ReminderSchedule::Once { due: due_time };

    let phase_one = rem02_upsert_and_dedup(instance, &entity_id, due_time, schedule).await?;
    rem02_verify_and_cancel(instance, &entity_id, due_time, schedule, &phase_one).await?;
    rem02_verify_canceled(instance, due_time, &phase_one).await
}

async fn rem02_assert_refusals<Instance: DurableInstance>(
    entity: &crate::durable::EntityRef<LedgerAccount, Instance::Backend>,
    reminders: &crate::durable::MnesisReminders<Instance::Backend>,
    scope: &OwnedStreamScope,
    due_time: PersistentTimestamp,
    draft: &ReminderDraft,
) -> LawResult<Instance> {
    match entity
        .handle_with_reminders(NoOpCommand, core::slice::from_ref(draft))
        .await
    {
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Prepare(PrepareError::ReminderRequiresEvents)
            ) => {}
        Err(err) => {
            return Err(extract_entity_error(
                "Err(EntityError::Store(Resolution::Prepare(PrepareError::ReminderRequiresEvents)))",
                err,
            ));
        }
        Ok(ok) => {
            return Err(unexpected_outcome(
                "Err(EntityError::Store(Resolution::Prepare(PrepareError::ReminderRequiresEvents)))",
                ok,
            ));
        }
    }

    let rejected = entity
        .handle_with_reminders(Debit(999), core::slice::from_ref(draft))
        .await
        .map_err(|err| extract_entity_error("REM-02 rejected Debit(999)", err))?;
    check_outcome_eq(
        &rejected,
        &Decision::Rejected(InsufficientBalance {
            balance: 0,
            requested: 999,
        }),
        "Decision::Rejected",
    )?;
    let before = reminders
        .load_actionable(scope, due_time, None, BATCH_LIMIT)
        .await
        .map_err(|err| map_reminder_error("REM-02 pre-commit load failed", err))?;
    check_invariant(before.records().is_empty(), || {
        String::from("REM-02 NoOp or rejected command persisted reminder mutations")
    })
}

async fn rem02_upsert_and_dedup<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    due_time: PersistentTimestamp,
    schedule: ReminderSchedule,
) -> LawResult<Instance, Rem02PhaseOne> {
    with_app(instance, async |app, _store| {
        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let scope = entity.reminder_scope();
        let draft = ReminderDraft::upsert(REM02_ID, schedule, REM02_BODY).map_err(|err| {
            invariant_violated(format!("REM-02 ReminderDraft::upsert failed: {err:?}"))
        })?;
        let reminders = app.reminders_for::<LedgerAccount, _>();
        rem02_assert_refusals::<Instance>(&entity, &reminders, &scope, due_time, &draft).await?;

        let cmd_id = entity
            .issue_command_id()
            .await
            .map_err(|err| extract_entity_error("REM-02 issue cmd id", err))?;
        let cmd_payload = b"rem-02-upsert";
        let committed = entity
            .handle_with_id_and_reminders(
                cmd_id,
                cmd_payload,
                Credit(10),
                core::slice::from_ref(&draft),
            )
            .await
            .map_err(|err| extract_entity_error("REM-02 commit upsert reminder", err))?;
        check_outcome_eq(
            &committed,
            &Handled::Decided(Decision::Changed(AccountState {
                balance: 10,
                applied: 1,
            })),
            "Handled::Decided(Decision::Changed(10, 1))",
        )?;

        let altered_draft = ReminderDraft::upsert(REM02_ID, schedule, b"rem-02-altered".as_slice())
            .map_err(|err| {
                invariant_violated(format!("REM-02 altered ReminderDraft failed: {err:?}"))
            })?;
        match entity
            .handle_with_id_and_reminders(
                cmd_id,
                cmd_payload,
                Credit(10),
                core::slice::from_ref(&altered_draft),
            )
            .await
        {
            Err(EntityError::Store(resolution))
                if matches!(
                    resolution.as_ref(),
                    Resolution::Retention(DeduplicationStop::ConflictingPayload)
                ) => {}
            Err(err) => {
                return Err(extract_entity_error(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    err,
                ));
            }
            Ok(ok) => {
                return Err(unexpected_outcome(
                    "Err(EntityError::Store(Resolution::Retention(DeduplicationStop::ConflictingPayload)))",
                    ok,
                ));
            }
        }

        let retry = entity
            .handle_with_id_and_reminders(
                cmd_id,
                cmd_payload,
                Credit(10),
                core::slice::from_ref(&draft),
            )
            .await
            .map_err(|err| extract_entity_error("REM-02 retry identical reminder draft", err))?;
        check_outcome_eq(
            &retry,
            &Handled::Recorded(Recorded {
                accepted: Accepted::Changed(()),
                version: Some(Version::INITIAL),
            }),
            "Handled::Recorded on identical retry",
        )?;

        let loaded = reminders
            .load_actionable(&scope, due_time, None, BATCH_LIMIT)
            .await
            .map_err(|err| map_reminder_error("REM-02 load after upsert failed", err))?;
        rem02_extract_initial_record(scope, loaded.records())
    })
    .await
}

fn rem02_extract_initial_record<SetupError, StoreError>(
    scope: OwnedStreamScope,
    records: &[crate::ports::reminder::ReminderRecord],
) -> Result<Rem02PhaseOne, super::DurableConformanceFailure<SetupError, StoreError>> {
    check_invariant(records.len() == 1, || {
        format!(
            "REM-02 expected 1 reminder after retry, observed {}",
            records.len()
        )
    })?;
    let record = &records[0];
    let generation = record.head().generation();
    check_invariant(generation == ReminderGeneration::FIRST, || {
        format!("REM-02 retry bumped ReminderGeneration: observed {generation:?}")
    })?;
    Ok(Rem02PhaseOne {
        scope,
        key: record.head().key().clone(),
        generation,
    })
}

async fn rem02_verify_and_cancel<Instance: DurableInstance>(
    instance: &Instance,
    entity_id: &str,
    due_time: PersistentTimestamp,
    schedule: ReminderSchedule,
    phase_one: &Rem02PhaseOne,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let reminders = app.reminders_for::<LedgerAccount, _>();
        let loaded = reminders
            .load_actionable(&phase_one.scope, due_time, None, BATCH_LIMIT)
            .await
            .map_err(|err| map_reminder_error("REM-02 load after reopen failed", err))?;
        check_invariant(loaded.records().len() == 1, || {
            format!(
                "REM-02 reminder lost across reopen: count={}",
                loaded.records().len()
            )
        })?;
        let recovered = &loaded.records()[0];
        check_invariant(
            recovered.head().schedule() == schedule
                && recovered.head().generation() == phase_one.generation
                && recovered.payload() == REM02_BODY,
            || {
                format!(
                    "REM-02 recovered reminder mismatch: schedule={:?}, gen={:?}",
                    recovered.head().schedule(),
                    recovered.head().generation()
                )
            },
        )?;

        let entity = app.entity::<LedgerAccount, _>(entity_id.to_owned());
        let cancel_draft = ReminderDraft::cancel(REM02_ID);
        let canceled = entity
            .handle_with_reminders(Credit(5), &[cancel_draft])
            .await
            .map_err(|err| extract_entity_error("REM-02 atomic cancel commit", err))?;
        check_outcome_eq(
            &canceled,
            &Decision::Changed(AccountState {
                balance: 15,
                applied: 2,
            }),
            "Decision::Changed(15, 2)",
        )
    })
    .await
}

async fn rem02_verify_canceled<Instance: DurableInstance>(
    instance: &Instance,
    due_time: PersistentTimestamp,
    phase_one: &Rem02PhaseOne,
) -> LawResult<Instance> {
    with_app(instance, async |app, _store| {
        let reminders = app.reminders_for::<LedgerAccount, _>();
        let snap = reminders
            .load_record(&phase_one.key)
            .await
            .map_err(|err| map_reminder_error("REM-02 load_record after cancel failed", err))?;
        check_invariant(snap.record().is_none(), || {
            String::from("REM-02 canceled reminder still present after reopen")
        })?;
        let actionable = reminders
            .load_actionable(&phase_one.scope, due_time, None, BATCH_LIMIT)
            .await
            .map_err(|err| map_reminder_error("REM-02 load_actionable after cancel failed", err))?;
        check_invariant(actionable.records().is_empty(), || {
            String::from("REM-02 canceled reminder still returned by load_actionable")
        })
    })
    .await
}
