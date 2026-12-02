use super::{
    Attempt, Authority, Claim, Clear, Confirmed, DUE, DURABLE, Decision, EPOCH, Event,
    ExternalEffectConfirmed, Head, HostingEpoch, IDEMPOTENT, NEXT_EPOCH, NOW, Progress,
    PublicationObservation, Quarantine, QuarantinePoison, RECONCILED, RecipientCommitted,
    ReconciliationObservation, Refusal, Refused, Stamp, TOKEN, Time, Token, UncertainPublication,
    Unknown, Unresolved, Update, authority, check_write, claim, decide, publish, restored, write,
};

const FIRST: Time = Time::from_unix_millis(1);
const DEADLINE: Time = Time::from_unix_millis(12);
const DELAYED: Time = Time::from_unix_millis(13);
const FRESH_DEADLINE: Time = Time::from_unix_millis(20);

#[derive(Clone, Copy, Debug)]
enum Deadline {
    Enforced(Time),
    Missing,
}

#[derive(Clone, Copy)]
struct Delivery {
    attempt: Stamp<'static>,
    deadline: Deadline,
}

impl Delivery {
    fn permitted_at(&self, now: Time) -> bool {
        match self.deadline {
            Deadline::Enforced(deadline) => now < deadline,
            Deadline::Missing => true,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Effect {
    Applied,
    Duplicate,
    Expired,
}

#[derive(Default)]
struct Provider {
    effects: Vec<Stamp<'static>>,
    admitted: Vec<Delivery>,
    key: Option<Key>,
}

struct Key {
    token: Token<'static>,
    expires: Time,
}

#[derive(Clone, Copy)]
enum StatusApi {
    ReadOnly,
    CancellationRequired,
}

impl Provider {
    fn admit(&mut self, attempt: Stamp<'static>, deadline: Deadline) -> usize {
        self.admitted.push(Delivery { attempt, deadline });
        self.admitted.len() - 1
    }

    fn apply(&mut self, index: usize, now: Time) -> Effect {
        let delivery = self.admitted[index];
        if !delivery.permitted_at(now) {
            return Effect::Expired;
        }
        if self
            .key
            .as_ref()
            .is_some_and(|key| key.token == *delivery.attempt.token() && now < key.expires)
        {
            return Effect::Duplicate;
        }
        self.effects.push(delivery.attempt);
        Effect::Applied
    }

    fn remember(&mut self, token: Token<'static>, expires: Time) {
        self.key = Some(Key { token, expires });
    }

    fn query(&self, api: StatusApi, now: Time) -> ReconciliationObservation {
        if matches!(api, StatusApi::CancellationRequired) {
            return ReconciliationObservation::Unknown;
        }
        if !self.effects.is_empty() {
            return ReconciliationObservation::ConfirmedApplied;
        }
        if self
            .admitted
            .iter()
            .any(|delivery| delivery.permitted_at(now))
        {
            return ReconciliationObservation::Unknown;
        }
        ReconciliationObservation::ProvenNeverApplied { retry_at: now }
    }
}

fn record_unknown(
    route: super::Route<'static>,
    head: &Head<'static>,
    disposition: UncertainPublication,
) -> Head<'static> {
    let event = publish(head, Unknown(disposition));
    let progress = match disposition {
        UncertainPublication::RetryAt(due) => Progress::RetryAt {
            due,
            prior: Unresolved,
        },
        UncertainPublication::Reconcile => Progress::Reconciling,
        UncertainPublication::Quarantine => Progress::Quarantined(Quarantine::Unresolved),
    };
    check_write(decide(route, EPOCH, head, event), head, EPOCH, progress)
}

fn idempotent_retry() -> Head<'static> {
    record_unknown(
        IDEMPOTENT,
        &restored(EPOCH, 1, Progress::Publishing(Clear)),
        UncertainPublication::RetryAt(DUE),
    )
}

#[test]
fn finite_provider_coverage_protects_both_arrival_orders() {
    let original_head = restored(EPOCH, 1, Progress::Publishing(Clear));
    let retry = idempotent_retry();
    let claimed = claim(decide(IDEMPOTENT, EPOCH, &retry, NOW));
    let replay = *claimed.update().next().stamp();
    let original = *original_head.stamp();
    assert_eq!(original.token(), replay.token());
    assert_ne!(original.revision(), replay.revision());

    for (early, late) in [(original, replay), (replay, original)] {
        for (deadline, expected) in [
            (Deadline::Enforced(DEADLINE), Effect::Expired),
            (Deadline::Missing, Effect::Applied),
        ] {
            let mut provider = Provider::default();
            let first = provider.admit(early, Deadline::Enforced(DEADLINE));
            let second = provider.admit(late, deadline);
            let applied = provider.apply(first, DUE);
            assert_eq!(applied, Effect::Applied);
            provider.remember(TOKEN, DEADLINE);
            let applied = provider.apply(second, DELAYED);
            assert_eq!(applied, expected);
            let count = if expected == Effect::Expired { 1 } else { 2 };
            assert_eq!(provider.effects.len(), count);
            assert_eq!(provider.effects[0], early);
        }
    }

    let mut provider = Provider::default();
    let first = provider.admit(original, Deadline::Enforced(DEADLINE));
    let retry = provider.admit(replay, Deadline::Enforced(DEADLINE));
    let initial = provider.apply(first, FIRST);
    assert_eq!(initial, Effect::Applied);
    provider.remember(TOKEN, DEADLINE);
    let deduplicated = provider.apply(retry, DUE);
    assert_eq!(deduplicated, Effect::Duplicate);
    let expired = provider.apply(retry, DEADLINE);
    assert_eq!(expired, Effect::Expired);
}

struct FiniteRetry {
    provider: Provider,
    row: Head<'static>,
    deadline: Time,
}

impl FiniteRetry {
    fn new(deadline: Time) -> Self {
        let mut provider = Provider::default();
        let original = restored(EPOCH, 1, Progress::Publishing(Clear));
        let _first = provider.admit(*original.stamp(), Deadline::Enforced(deadline));
        Self {
            provider,
            row: idempotent_retry(),
            deadline,
        }
    }

    fn claim(&mut self, now: Time) -> Option<Claim<'static>> {
        let event = if now < self.deadline {
            Event::Claim { now }
        } else {
            Event::QuarantineRetry
        };
        match decide(IDEMPOTENT, EPOCH, &self.row, event).expect("scheduled retry") {
            Decision::Claim(claim) => {
                self.persist(claim.update());
                Some(claim)
            }
            Decision::Write(update) => {
                self.persist(&update);
                None
            }
            unexpected => panic!("expected claim or quarantine, got {unexpected:?}"),
        }
    }

    fn submit(&mut self, claim: &Claim<'static>, now: Time) -> Option<usize> {
        assert_eq!(claim.update().next(), &self.row);
        assert_eq!(self.row.stamp().epoch(), EPOCH);
        if now >= self.deadline {
            self.row = record_unknown(IDEMPOTENT, &self.row, UncertainPublication::Quarantine);
            return None;
        }
        Some(
            self.provider
                .admit(*self.row.stamp(), Deadline::Enforced(self.deadline)),
        )
    }

    fn persist(&mut self, update: &Update<'static>) {
        let admitted = update.check(authority(EPOCH), &self.row);
        assert_eq!(admitted, Ok(()));
        self.row = *update.next();
    }
}

#[test]
fn losing_provider_coverage_before_claim_or_before_admission_quarantines_the_retry() {
    let quarantine = Progress::Quarantined(Quarantine::Unresolved);
    let mut expired = FiniteRetry::new(DEADLINE);
    let no_claim = expired.claim(DEADLINE);
    assert_eq!(no_claim, None);
    assert_eq!(expired.row.progress(), quarantine);
    assert_eq!(expired.provider.admitted.len(), 1);
    assert_eq!(
        decide(IDEMPOTENT, EPOCH, &expired.row, NOW),
        Err(Refusal::WrongPhase {
            progress: quarantine
        })
    );

    let mut delayed = FiniteRetry::new(DEADLINE);
    let held = delayed.claim(DUE).expect("covered at claim");
    let refused = delayed.submit(&held, DEADLINE);
    assert_eq!(refused, None);
    assert_eq!(delayed.row.progress(), quarantine);
    assert_eq!(delayed.provider.admitted.len(), 1);

    let mut covered = FiniteRetry::new(DEADLINE);
    let held = covered.claim(DUE).expect("covered at claim");
    let dispatched = covered.submit(&held, DUE);
    assert_eq!(dispatched, Some(1));
    assert_eq!(covered.provider.admitted.len(), 2);
    for attempt in &covered.provider.admitted {
        assert_eq!(attempt.attempt.token(), &TOKEN);
        assert!(!attempt.permitted_at(DEADLINE));
    }
}

fn reconcile(
    head: &Head<'static>,
    observation: ReconciliationObservation,
) -> Result<Decision<'static>, Refusal> {
    let event = Event::Reconciliation {
        attempt: *head.stamp(),
        observation,
    };
    decide(RECONCILED, NEXT_EPOCH, head, event)
}

fn adopt_query() -> Head<'static> {
    let sending = restored(EPOCH, 1, Progress::Publishing(Clear));
    let reconciling = record_unknown(RECONCILED, &sending, UncertainPublication::Reconcile);
    let take = decide(
        RECONCILED,
        NEXT_EPOCH,
        &reconciling,
        Event::TakeReconciliation,
    );
    let current = check_write(take, &reconciling, NEXT_EPOCH, Progress::Reconciling);
    let query = decide(RECONCILED, NEXT_EPOCH, &current, Event::TakeReconciliation);
    assert_eq!(query, Ok(Decision::QueryReconciliation));
    current
}

fn retry_after_absence(
    provider: &mut Provider,
    row: &Head<'static>,
    proof: ReconciliationObservation,
    now: Time,
) -> usize {
    let retry = check_write(
        reconcile(row, proof),
        row,
        NEXT_EPOCH,
        Progress::RetryAt {
            due: now,
            prior: Clear,
        },
    );
    let new_attempt = claim(decide(RECONCILED, NEXT_EPOCH, &retry, Event::Claim { now }));
    provider.admit(
        *new_attempt.update().next().stamp(),
        Deadline::Enforced(FRESH_DEADLINE),
    )
}

#[test]
fn a_pending_external_operation_can_complete_after_an_empty_lookup() {
    let sending = restored(EPOCH, 1, Progress::Publishing(Clear));
    let query = adopt_query();
    let mut provider = Provider::default();
    let first = provider.admit(*sending.stamp(), Deadline::Enforced(DEADLINE));

    for api in [StatusApi::ReadOnly, StatusApi::CancellationRequired] {
        let answer = provider.query(api, FIRST);
        assert_eq!(answer, ReconciliationObservation::Unknown);
        assert_eq!(reconcile(&query, answer), Ok(Decision::AwaitReconciliation));
        assert_eq!(provider.admitted.len(), 1);
        assert_eq!(provider.effects, []);
    }
    // The original attempt can still apply, including after a status request
    // which would require cancellation. No cancellation or send took place.
    let applied = provider.apply(first, DUE);
    assert_eq!(applied, Effect::Applied);
    let report = provider.query(StatusApi::ReadOnly, DUE);
    let _settled = check_write(
        reconcile(&query, report),
        &query,
        NEXT_EPOCH,
        Progress::Published(ExternalEffectConfirmed),
    );
    assert_eq!(provider.effects.len(), 1);

    let mut provider = Provider::default();
    let original = provider.admit(*sending.stamp(), Deadline::Enforced(DEADLINE));
    let faulty = ReconciliationObservation::ProvenNeverApplied { retry_at: FIRST };
    let retry = retry_after_absence(&mut provider, &query, faulty, FIRST);
    let late = provider.apply(original, DUE);
    let repeated = provider.apply(retry, DUE);
    assert_eq!((late, repeated), (Effect::Applied, Effect::Applied));
    assert_eq!(provider.effects.len(), 2);
}

#[test]
fn enforced_expiry_and_an_authoritative_absence_allow_a_fresh_external_attempt() {
    let mut provider = Provider::default();
    let original = provider.admit(
        *restored(EPOCH, 1, Progress::Publishing(Clear)).stamp(),
        Deadline::Enforced(DEADLINE),
    );
    let query = adopt_query();
    let expired = provider.query(StatusApi::ReadOnly, DEADLINE);
    assert_eq!(
        expired,
        ReconciliationObservation::ProvenNeverApplied { retry_at: DEADLINE }
    );
    let retry = retry_after_absence(&mut provider, &query, expired, DEADLINE);
    let late = provider.apply(original, DEADLINE);
    let permitted = provider.apply(retry, DEADLINE);
    assert_eq!((late, permitted), (Effect::Expired, Effect::Applied));
    assert_eq!(provider.effects.len(), 1);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Report {
    attempt: Stamp<'static>,
    observation: PublicationObservation,
    evidence: &'static [u8],
}

struct Ledger {
    row: Head<'static>,
    reports: Vec<Report>,
}

impl Ledger {
    fn observe(
        &mut self,
        epoch: HostingEpoch,
        report: Report,
    ) -> Result<Decision<'static>, Refusal> {
        self.reports.push(report);
        let event = Event::Publication {
            attempt: report.attempt,
            observation: report.observation,
        };
        decide(DURABLE, epoch, &self.row, event)
    }

    fn commit(
        &mut self,
        authority: Authority<'_>,
        update: &Update<'static>,
    ) -> Result<(), Refusal> {
        update.check(authority, &self.row)?;
        self.row = *update.next();
        Ok(())
    }
}

#[test]
fn late_evidence_survives_terminal_progress_and_a_lost_compare_and_write() {
    let initial = restored(EPOCH, 1, Progress::Publishing(Clear));
    let receipt = Report {
        attempt: *initial.stamp(),
        observation: Confirmed(RecipientCommitted),
        evidence: b"recipient result 7 at commit 81, original signature",
    };
    let retry = record_unknown(DURABLE, &initial, UncertainPublication::RetryAt(DUE));
    let claim = claim(decide(DURABLE, NEXT_EPOCH, &retry, NOW));
    let active = *claim.update().next();
    let refusal = Report {
        attempt: *active.stamp(),
        observation: Refused {
            evidence: Attempt,
            disposition: QuarantinePoison,
        },
        evidence: b"attempt 3 refusal, original signature",
    };
    let mut ledger = Ledger {
        row: active,
        reports: Vec::new(),
    };
    let refused = write(ledger.observe(NEXT_EPOCH, refusal));
    let saved = ledger.commit(authority(NEXT_EPOCH), &refused);
    assert_eq!(saved, Ok(()));
    let terminal = ledger.row;
    let progress = Progress::Quarantined(Quarantine::Poison(Unresolved));
    assert_eq!(terminal.progress(), progress);
    let late = ledger.observe(NEXT_EPOCH, receipt);
    assert_eq!(late, Err(Refusal::WrongPhase { progress }));
    let Ledger {
        row: restored_terminal,
        reports: restored_reports,
    } = ledger;
    assert_eq!(restored_terminal, terminal);
    assert_eq!(restored_reports, [refusal, receipt]);
    let reread = decide(DURABLE, NEXT_EPOCH, &restored_terminal, NOW);
    assert_eq!(reread, Err(Refusal::WrongPhase { progress }));

    let receipt = Report {
        attempt: *active.stamp(),
        observation: Confirmed(RecipientCommitted),
        evidence: b"recipient result 7 at commit 81, retry signature",
    };
    let mut ledger = Ledger {
        row: active,
        reports: Vec::new(),
    };
    let commit = write(ledger.observe(NEXT_EPOCH, receipt));
    let competing = write(ledger.observe(NEXT_EPOCH, refusal));
    let winner = ledger.commit(authority(NEXT_EPOCH), &competing);
    assert_eq!(winner, Ok(()));
    let loser = ledger.commit(authority(NEXT_EPOCH), &commit);
    assert_eq!(loser, Err(Refusal::SupersededWrite));
    let Ledger {
        row: restored_terminal,
        reports: restored_reports,
    } = ledger;
    assert_eq!(restored_terminal, terminal);
    assert_eq!(restored_reports, [receipt, refusal]);
    let reread = decide(DURABLE, NEXT_EPOCH, &restored_terminal, NOW);
    assert_eq!(reread, Err(Refusal::WrongPhase { progress }));
}
