//! Late handover callbacks and cross-host effects after a planned cutover (`FAIL-08`, `REM-06`,
//! `F-39`, `OUT-05`).
//!
//! HOST holds epoch 1 and REPLACEMENT adopts the scope at epoch 2 through the planned cutover.
//! HOST's dispatcher and relay pause at a gate across the cutover, then resume with their epoch-1
//! work.

use core::future::Future;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::domain::durable::StreamVersion;
use crate::domain::placement::{MigrationGateRefusal, QuiescenceRefusal};
use crate::durable::placement::{FenceRefusal, InMemoryAssignmentError, PlacementClaim};
use crate::durable::{
    AuthorityError, EntityError, Handled, HostingEpoch, MnesisOutbox, MnesisReminders,
    MnesisRemindersError, OutboxDelivery, QuiesceError, ReminderRefusal, Resolution,
};
use crate::ports::outbox::{
    FixedOutboxClock, OutboxDispatch, OutboxDraft, OutboxRelay, OutboxRelayConfig,
    OutboxShutdownReason, OutboxTime, OutboxTransportPort, OwnedOutboxRoute, OwnedOutboxStamp,
    PublicationAck, PublicationConfirmation, PublicationOutcome,
};
use crate::ports::placement::{
    AbortOutcome, AttemptEnd, GrantRenewal, MigrationAuthorityPort, MigrationPortError,
    MigrationRefusal, PlacementAuthorityPort, PlacementPortError, SourceFreeze,
};
use crate::ports::reminder::{
    ActionableReminders, OwnedReminderKey, OwnedStreamScope, PersistentTimestamp,
    ReminderClaimProposal, ReminderCommit, ReminderConsumptionProposal, ReminderCycleReport,
    ReminderDeliveryOutcome, ReminderDeliveryPort, ReminderDispatch, ReminderDispatcher,
    ReminderDraft, ReminderItemFailure, ReminderPort, ReminderSchedule, ReminderSnapshot,
};

use super::super::super::Gate;
use super::super::super::native::{CHANGE, Command, Observations};
use super::{
    DEADLINE, Failure, Fault, Observed, PlannedHost, PlannedScenario, SETTLE, TERM, Wallets,
    attempt, changed, cut_over, reserve_refusal,
};

/// When the witnesses' reminder falls due, in persistent-clock milliseconds.
const DUE: u64 = 1_000;
/// When a rescheduled reminder falls due.
const RESCHEDULED: u64 = 5_000;
/// Past the outbox relay's standard initial retry backoff after `DUE`.
const RETRY: u64 = 2_000;

type Cycle = ReminderCycleReport<MnesisRemindersError<Fault>, Failure>;

fn hosting(value: u64) -> HostingEpoch {
    HostingEpoch::new(attempt(value))
}

fn at(millis: u64) -> PersistentTimestamp {
    PersistentTimestamp::from_unix_millis(millis)
}

fn once(due: u64) -> ReminderDraft {
    ReminderDraft::upsert(
        b"tick".as_slice(),
        ReminderSchedule::Once { due: at(due) },
        b"tick".as_slice(),
    )
    .expect("a valid once schedule")
}

/// Whether HOST keeps the wallet's actor resident across the cutover.
#[derive(Clone, Copy, Debug)]
enum Residency {
    Resident,
    Cold,
}

/// A reminder store that counts consumption commits and, when `reload` is set, waits there before
/// each record reload.
struct CountedReminders {
    reminders: MnesisReminders<Observed>,
    reload: Option<Arc<Gate>>,
    consumptions: AtomicUsize,
}

impl CountedReminders {
    fn new(reminders: MnesisReminders<Observed>, reload: Option<Arc<Gate>>) -> Arc<Self> {
        Arc::new(Self {
            reminders,
            reload,
            consumptions: AtomicUsize::new(0),
        })
    }

    fn consumptions(&self) -> usize {
        self.consumptions.load(Ordering::Acquire)
    }
}

impl ReminderPort for CountedReminders {
    type Error = MnesisRemindersError<Fault>;

    fn load_actionable(
        &self,
        scope: &OwnedStreamScope,
        now: PersistentTimestamp,
        after: Option<&OwnedReminderKey>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableReminders, Self::Error>> + Send {
        self.reminders.load_actionable(scope, now, after, limit)
    }

    async fn load_record(&self, key: &OwnedReminderKey) -> Result<ReminderSnapshot, Self::Error> {
        if let Some(reload) = &self.reload {
            reload.wait().await;
        }
        self.reminders.load_record(key).await
    }

    fn commit_claim(
        &self,
        proposal: &ReminderClaimProposal,
    ) -> impl Future<Output = Result<ReminderCommit, Self::Error>> + Send {
        self.reminders.commit_claim(proposal)
    }

    async fn commit_consumption(
        &self,
        proposal: &ReminderConsumptionProposal,
    ) -> Result<ReminderCommit, Self::Error> {
        self.consumptions.fetch_add(1, Ordering::Release);
        self.reminders.commit_consumption(proposal).await
    }
}

/// Delivers each claimed reminder into one host's wallet, after `pause` when one is set.
struct WalletReminders {
    wallet: Arc<Wallets>,
    applied: Arc<Observations>,
    pause: Option<Arc<Gate>>,
    delivered: Mutex<Vec<ReminderDispatch>>,
    outcomes: Mutex<Vec<ReminderDeliveryOutcome>>,
}

impl WalletReminders {
    fn new(wallet: Arc<Wallets>, pause: Option<Arc<Gate>>) -> Arc<Self> {
        Arc::new(Self {
            wallet,
            applied: Arc::default(),
            pause,
            delivered: Mutex::default(),
            outcomes: Mutex::default(),
        })
    }

    fn outcomes(&self) -> Vec<ReminderDeliveryOutcome> {
        self.outcomes.lock().clone()
    }

    fn applied(&self) -> usize {
        self.applied.decisions()
    }

    fn generations(&self) -> Vec<u64> {
        self.delivered
            .lock()
            .iter()
            .map(|dispatch| dispatch.token().generation().get().get())
            .collect()
    }
}

impl ReminderDeliveryPort for WalletReminders {
    type Error = Failure;

    async fn deliver(
        &self,
        dispatch: &ReminderDispatch,
    ) -> Result<ReminderDeliveryOutcome, Self::Error> {
        if let Some(pause) = &self.pause {
            pause.wait().await;
        }
        self.delivered.lock().push(dispatch.clone());
        let command = Command::of(CHANGE, &self.applied);
        let outcome = match self
            .wallet
            .deliver_reminder::<Command, 0>(dispatch, command)
            .await
        {
            Ok(Handled::Decided(_)) => ReminderDeliveryOutcome::Consumed,
            Ok(Handled::Recorded(_)) => ReminderDeliveryOutcome::AlreadyConsumed,
            Err(EntityError::ReminderRefused(
                ReminderRefusal::Absent | ReminderRefusal::StaleDelivery,
            )) => ReminderDeliveryOutcome::Stale,
            Err(EntityError::ReminderRefused(ReminderRefusal::EpochFenced(mismatch))) => {
                ReminderDeliveryOutcome::EpochFenced {
                    observed: mismatch.current(),
                }
            }
            Err(failure) => return Err(failure),
        };
        self.outcomes.lock().push(outcome);
        Ok(outcome)
    }
}

/// Publishes each outbox intent into the recipient wallet, which deduplicates by delivery token,
/// and reports `confirmation` for it.
struct WalletTransport {
    recipient: Arc<Wallets>,
    applied: Arc<Observations>,
    pause: Option<Arc<Gate>>,
    confirmation: PublicationConfirmation,
    attempts: Mutex<Vec<OwnedOutboxStamp>>,
}

impl WalletTransport {
    fn new(
        recipient: &Arc<Wallets>,
        pause: Option<Arc<Gate>>,
        confirmation: PublicationConfirmation,
    ) -> Arc<Self> {
        Arc::new(Self {
            recipient: Arc::clone(recipient),
            applied: Arc::default(),
            pause,
            confirmation,
            attempts: Mutex::default(),
        })
    }

    fn applied(&self) -> usize {
        self.applied.decisions()
    }

    fn attempts(&self) -> Vec<OwnedOutboxStamp> {
        self.attempts.lock().clone()
    }
}

impl OutboxTransportPort for WalletTransport {
    type Error = Failure;

    async fn publish(&self, dispatch: &OutboxDispatch) -> Result<PublicationOutcome, Self::Error> {
        if let Some(pause) = &self.pause {
            pause.wait().await;
        }
        self.attempts.lock().push(dispatch.attempt_stamp());
        let delivery = OutboxDelivery {
            token: dispatch.intent().token(),
            payload: dispatch.intent().payload(),
        };
        self.recipient
            .deliver_outbox::<Command, 0>(delivery, Command::of(CHANGE, &self.applied))
            .await
            .map(|_| PublicationOutcome::Confirmed(self.confirmation))
    }
}

impl PlannedScenario {
    /// Freeze HOST's `wallet`, quiesce it, and let REPLACEMENT adopt it with one command.
    async fn hand_off(&self, host: &Arc<Wallets>, expected: u32) -> SourceFreeze {
        let freeze = self.freeze("wallet", 1).await;
        let _image = host.quiesce(&freeze).await.expect("quiescence records");
        let replacement = self.replacement.wallet("wallet");
        assert_eq!(
            changed(replacement.handle::<Command, 0>(self.change()).await),
            expected
        );
        freeze
    }

    /// Schedule the reminder on HOST at epoch 1, then retire the actor when HOST runs cold.
    async fn schedule(&self, residency: Residency) -> Arc<Wallets> {
        let host = self.host().wallet("wallet");
        assert_eq!(
            changed(
                host.handle_with_reminders::<Command, 0>(self.change(), &[once(DUE)])
                    .await
            ),
            1
        );
        if matches!(residency, Residency::Cold) {
            let retired = self
                .host()
                .family
                .entities()
                .retire_entity(&"wallet".to_owned())
                .await;
            assert!(retired.is_ok(), "{retired:?}");
        }
        host
    }

    fn reminders(
        &self,
        delivery: &Arc<WalletReminders>,
    ) -> ReminderDispatcher<MnesisReminders<Observed>, WalletReminders> {
        ReminderDispatcher::standard(
            Arc::new(self.replacement.port.reminders()),
            Arc::clone(delivery),
        )
    }

    /// REPLACEMENT's dispatcher applies the reminder once at epoch 2, and a second cycle finds
    /// nothing left.
    async fn replacement_applies_once(&self, scope: &OwnedStreamScope) -> Arc<WalletReminders> {
        let delivery = WalletReminders::new(self.replacement.wallet("wallet"), None);
        let dispatcher = self.reminders(&delivery);
        let first = dispatcher
            .drain_scope(scope, hosting(2), at(DUE))
            .await
            .expect("REPLACEMENT's cycle");
        assert_eq!((first.adopted, first.consumed), (1, 1), "{first:?}");
        let second = dispatcher
            .drain_scope(scope, hosting(2), at(DUE))
            .await
            .expect("REPLACEMENT's second cycle");
        assert_eq!((second.inspected, second.consumed), (0, 0), "{second:?}");
        assert_eq!(
            delivery.applied(),
            1,
            "REPLACEMENT applies the reminder once"
        );
        delivery
    }
}

fn spawn_cycle<Store, Delivery>(
    dispatcher: ReminderDispatcher<Store, Delivery>,
    scope: &OwnedStreamScope,
) -> JoinHandle<ReminderCycleReport<Store::Error, Delivery::Error>>
where
    Store: ReminderPort,
    Delivery: ReminderDeliveryPort,
{
    let scope = scope.clone();
    tokio::spawn(async move {
        dispatcher
            .drain_scope(&scope, hosting(1), at(DUE))
            .await
            .expect("HOST's cycle")
    })
}

async fn joined<T>(task: JoinHandle<T>) -> T {
    timeout(DEADLINE, task)
        .await
        .expect("the task finishes")
        .expect("joined")
}

/// HOST's epoch-1 writer is refused stale against REPLACEMENT's epoch 2.
fn assert_stale(failure: &Failure) {
    let EntityError::Store(resolution) = failure else {
        panic!("the writer must refuse a stale epoch: {failure:?}");
    };
    let Resolution::Authority(AuthorityError::Stale { offered, current }) = &**resolution else {
        panic!("the writer must refuse a stale epoch: {failure:?}");
    };
    assert_eq!((*offered, *current), (hosting(1), Some(hosting(2))));
}

/// `FAIL-08`: replayed quiescence records and aborts for a cut-over attempt return the recorded
/// end, even after a later commit clears the handoff.
#[tokio::test]
async fn fail08_replayed_handover_results_after_a_cutover_return_the_recorded_end() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let image = host.quiesce(&freeze).await.expect("quiescence records");
    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    let record = cut_over(&scenario.migration("wallet").await).clone();

    for offered in [1, 2] {
        let replayed = MigrationAuthorityPort::record_quiescence(
            &scenario.authority,
            &freeze,
            StreamVersion::new(offered),
        )
        .await
        .expect("a replayed record answers");
        assert_eq!(replayed, image, "the cutover's recorded image");
    }
    for _ in 0..2 {
        let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
            .await
            .expect("a replayed abort answers");
        assert_eq!(abort, AbortOutcome::CutOver(Box::new(record.clone())));
    }

    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past REPLACEMENT's lease");
    let refused = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the resident writer's epoch is stale");
    assert_stale(&refused);
    assert_eq!(changed(scenario.commit(&host).await), 3);
    let read = scenario.migration("wallet").await;
    assert_eq!(
        read.handoff, None,
        "a commit at a higher epoch clears the handoff"
    );
    assert_eq!(
        cut_over(&read),
        &record,
        "the attempt's end outlives the handoff"
    );
    let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
        .await
        .expect("a replayed abort answers");
    assert_eq!(abort, AbortOutcome::CutOver(Box::new(record.clone())));
    let replayed = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &freeze,
        StreamVersion::new(1),
    )
    .await
    .expect("a replayed record answers");
    assert_eq!(replayed, image, "the cutover's recorded image");

    drop(host);
    scenario.shut_down().await;
}

/// `FAIL-08`: a replayed abort of an aborted attempt answers the recorded end, an abort of an
/// unfrozen attempt is `WrongAttempt`, a late quiescence record never restarts the attempt, and
/// an abort replayed after the source lease lapsed reports the source ended.
#[tokio::test]
async fn fail08_replayed_aborts_answer_the_recorded_end_and_never_reopen_a_lapsed_source() {
    let mut scenario = PlannedScenario::boot();
    let other = scenario.host().wallet("other");
    assert_eq!(changed(scenario.commit(&other).await), 1);
    let aborted = scenario.freeze("other", 1).await;
    for _ in 0..2 {
        let abort = MigrationAuthorityPort::abort(&scenario.authority, &aborted)
            .await
            .expect("abort answers");
        assert_eq!(abort, AbortOutcome::Reopened);
    }
    assert_eq!(
        scenario.migration("other").await.last,
        Some(AttemptEnd::Aborted(aborted.clone()))
    );
    let unfrozen = SourceFreeze::new(
        attempt(2),
        scenario.claim("other").await,
        scenario.replacement.holder.clone(),
    )
    .expect("distinct target");
    let wrong = MigrationAuthorityPort::abort(&scenario.authority, &unfrozen).await;
    assert!(
        matches!(
            wrong,
            Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None }
            ))
        ),
        "{wrong:?}"
    );
    let late = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &aborted,
        StreamVersion::new(1),
    )
    .await;
    assert!(
        matches!(
            late,
            Err(MigrationPortError::Refused(
                MigrationRefusal::WrongAttempt { active: None }
            ))
        ),
        "{late:?}"
    );
    let read = scenario.migration("other").await;
    assert_eq!(
        read.active, None,
        "a late record never restarts the attempt"
    );
    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past the source lease");
    let ended = MigrationAuthorityPort::abort(&scenario.authority, &aborted)
        .await
        .expect("a replayed abort answers");
    assert!(
        matches!(
            ended,
            AbortOutcome::SourceEnded(FenceRefusal::Expired { .. })
        ),
        "{ended:?}"
    );
    drop(other);
    scenario.shut_down().await;
}

/// `F-39`: the source's delayed renewal of its epoch-1 lease after the cutover is fenced.
#[tokio::test]
async fn f39_a_delayed_source_renewal_after_the_cutover_is_fenced() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.hand_off(&host, 2).await;

    let renewed = PlacementAuthorityPort::renew(
        &scenario.authority,
        GrantRenewal {
            claim: freeze.source().clone(),
            term: TERM,
        },
    )
    .await;
    let Err(PlacementPortError::Fence(FenceRefusal::Epoch(mismatch))) = renewed else {
        panic!("the epoch-1 renewal is fenced by epoch 2: {renewed:?}");
    };
    assert_eq!(
        (mismatch.offered(), mismatch.current()),
        (hosting(1), Some(hosting(2)))
    );
    let holder: PlacementClaim = scenario.claim("wallet").await;
    assert_eq!(holder.holder, scenario.replacement.holder);
    assert_eq!(holder.epoch.get().get(), 2);
    drop(host);
    scenario.shut_down().await;
}

/// `FAIL-08`: a HOST quiescence held at the barrier while REPLACEMENT confirms is refused by the
/// re-observed gate and does not reopen HOST. A late quiescence then finds no freeze, the resident
/// writer refuses the next command as stale, and the command after that runs cold and is fenced
/// by the handoff.
#[tokio::test]
async fn fail08_a_quiescence_completing_after_the_cutover_does_not_reopen_the_source() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let quiescing = PlannedScenario::spawn_quiesce(&host, &freeze);
    sleep(SETTLE).await;
    assert!(!quiescing.is_finished(), "the barrier waits for the turn");
    let image = MigrationAuthorityPort::record_quiescence(
        &scenario.authority,
        &freeze,
        StreamVersion::new(1),
    )
    .await
    .expect("the recovered image records");
    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    assert_eq!(
        cut_over(&scenario.migration("wallet").await).recovery,
        image.recovery
    );

    drop(held);
    let lost = joined(in_flight).await;
    assert!(
        matches!(lost, Err(EntityError::Uncertain { .. })),
        "the held turn's write never lands, so its outcome is uncertain: {lost:?}"
    );
    let refused = joined(quiescing).await;
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Quiescence(QuiescenceRefusal::Gate(
                MigrationGateRefusal::Open
            )))
        ),
        "{refused:?}"
    );
    let late = host.quiesce(&freeze).await;
    assert!(matches!(late, Err(QuiesceError::NotFrozen)), "{late:?}");
    let stale = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the resident writer's epoch is stale");
    assert_stale(&stale);
    let late = host.quiesce(&freeze).await;
    assert!(matches!(late, Err(QuiesceError::NotFrozen)), "{late:?}");
    let epoch = host.hosting_epoch().await;
    assert!(
        matches!(epoch, Ok(None)),
        "the cold source stays cold: {epoch:?}"
    );
    let fenced = host
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the cold source is fenced by the handoff");
    assert!(
        matches!(
            reserve_refusal(&fenced),
            InMemoryAssignmentError::HandedOff(id) if *id == freeze.id()
        ),
        "{fenced:?}"
    );
    assert_eq!(scenario.events("wallet").await, 2);
    assert_eq!(
        scenario.claim("wallet").await.holder,
        scenario.replacement.holder
    );
    drop((host, replacement));
    scenario.shut_down().await;
}

/// `REM-06`: HOST's dispatcher paused between its epoch-1 claim and the record reload is fenced by
/// its own epoch check, so HOST never delivers; REPLACEMENT applies the reminder once.
#[tokio::test]
async fn rem06_a_claim_paused_before_its_reload_is_fenced_across_the_cutover() {
    for residency in [Residency::Resident, Residency::Cold] {
        let scenario = PlannedScenario::boot_direct();
        let host = scenario.schedule(residency).await;
        let scope = host.reminder_scope();
        let gate = Gate::closed();
        let delivery = WalletReminders::new(Arc::clone(&host), None);
        let store =
            CountedReminders::new(scenario.host().port.reminders(), Some(Arc::clone(&gate)));
        let cycle = spawn_cycle(
            ReminderDispatcher::standard(Arc::clone(&store), Arc::clone(&delivery)),
            &scope,
        );
        gate.entered(1).await;
        let _freeze = scenario.hand_off(&host, 2).await;

        gate.release.add_permits(1);
        let report = joined(cycle).await;
        assert_eq!(
            (
                report.claimed,
                report.fenced,
                report.fenced_by,
                report.consumed
            ),
            (1, 1, Some(Some(hosting(2))), 0),
            "{residency:?}: {report:?}"
        );
        assert_eq!(
            (delivery.generations(), store.consumptions()),
            (Vec::new(), 0),
            "{residency:?}"
        );
        let _replacement = scenario.replacement_applies_once(&scope).await;
        assert_eq!(scenario.events("wallet").await, 3, "{residency:?}");
        drop(host);
        scenario.shut_down().await;
    }
}

/// `REM-06`: a resident HOST's delivery paused across the cutover is refused as stale at
/// admission; the dispatcher counts it uncertain and never consumes, and REPLACEMENT applies the
/// reminder once.
#[tokio::test]
async fn rem06_a_resident_delivery_paused_across_the_cutover_is_stale_and_never_consumed() {
    let scenario = PlannedScenario::boot_direct();
    let host = scenario.schedule(Residency::Resident).await;
    let scope = host.reminder_scope();
    let gate = Gate::closed();
    let delivery = WalletReminders::new(Arc::clone(&host), Some(Arc::clone(&gate)));
    let store = CountedReminders::new(scenario.host().port.reminders(), None);
    let cycle = spawn_cycle(
        ReminderDispatcher::standard(Arc::clone(&store), Arc::clone(&delivery)),
        &scope,
    );
    gate.entered(1).await;
    let _freeze = scenario.hand_off(&host, 2).await;

    gate.release.add_permits(1);
    let report: Cycle = joined(cycle).await;
    assert_eq!(
        (report.claimed, report.uncertain, report.consumed),
        (1, 1, 0),
        "{report:?}"
    );
    let [ReminderItemFailure::DeliveryFailed { cause, .. }] = report.failures.as_slice() else {
        panic!("the stale delivery is reported: {report:?}");
    };
    assert_stale(cause);
    assert_eq!((delivery.applied(), store.consumptions()), (0, 0));
    let _replacement = scenario.replacement_applies_once(&scope).await;
    assert_eq!(scenario.events("wallet").await, 3);
    drop(host);
    scenario.shut_down().await;
}

/// Which host's delivery reaches the store first after the cutover.
#[derive(Clone, Copy, Debug)]
enum Order {
    HostFirst,
    ReplacementFirst,
}

/// `REM-06`: a cold HOST's delivery paused across the cutover classifies before its epoch check.
/// Before REPLACEMENT applies the reminder it is fenced by epoch 2 and attempts no consumption;
/// after, it is already consumed and its epoch-1 consumption commit is fenced. Either way
/// REPLACEMENT applies the reminder once.
#[tokio::test]
async fn rem06_a_cold_delivery_paused_across_the_cutover_is_fenced_in_either_order() {
    for order in [Order::HostFirst, Order::ReplacementFirst] {
        let scenario = PlannedScenario::boot_direct();
        let host = scenario.schedule(Residency::Cold).await;
        let scope = host.reminder_scope();
        let gate = Gate::closed();
        let delivery = WalletReminders::new(Arc::clone(&host), Some(Arc::clone(&gate)));
        let store = CountedReminders::new(scenario.host().port.reminders(), None);
        let cycle = spawn_cycle(
            ReminderDispatcher::standard(Arc::clone(&store), Arc::clone(&delivery)),
            &scope,
        );
        gate.entered(1).await;
        let _freeze = scenario.hand_off(&host, 2).await;

        let replacement = match order {
            Order::HostFirst => None,
            Order::ReplacementFirst => Some(scenario.replacement_applies_once(&scope).await),
        };
        gate.release.add_permits(1);
        let report: Cycle = joined(cycle).await;
        assert_eq!(
            (
                report.claimed,
                report.fenced,
                report.fenced_by,
                report.consumed,
                report.deduplicated
            ),
            (1, 1, Some(Some(hosting(2))), 0, 0),
            "{order:?}: {report:?}"
        );
        let expected = match order {
            Order::HostFirst => (
                ReminderDeliveryOutcome::EpochFenced {
                    observed: Some(hosting(2)),
                },
                0,
            ),
            Order::ReplacementFirst => (ReminderDeliveryOutcome::AlreadyConsumed, 1),
        };
        assert_eq!(
            (delivery.outcomes(), store.consumptions()),
            (vec![expected.0], expected.1),
            "{order:?}: no consumption commit after EpochFenced; a fenced one after AlreadyConsumed"
        );
        assert_eq!(delivery.applied(), 0, "{order:?}");
        if replacement.is_none() {
            let _replacement = scenario.replacement_applies_once(&scope).await;
        }
        assert_eq!(scenario.events("wallet").await, 3, "{order:?}");
        drop(host);
        scenario.shut_down().await;
    }
}

/// How REPLACEMENT changes the reminder while both hosts hold a dispatch of its first generation.
#[derive(Clone, Copy, Debug)]
enum Change {
    Cancel,
    Reschedule,
}

/// `REM-06`: REPLACEMENT cancels or reschedules the reminder at epoch 2 while HOST holds its
/// epoch-1 dispatch and REPLACEMENT's own dispatcher holds the adopted one. HOST's late delivery is
/// refused, REPLACEMENT's reports the old generation stale, and only a rescheduled generation
/// fires.
#[tokio::test]
async fn rem06_cancel_and_reschedule_on_the_target_fire_only_the_new_generation() {
    for change in [Change::Cancel, Change::Reschedule] {
        let scenario = PlannedScenario::boot_direct();
        let host = scenario.schedule(Residency::Resident).await;
        let scope = host.reminder_scope();
        let host_gate = Gate::closed();
        let host_delivery = WalletReminders::new(Arc::clone(&host), Some(Arc::clone(&host_gate)));
        let host_cycle = spawn_cycle(
            ReminderDispatcher::standard(
                Arc::new(scenario.host().port.reminders()),
                Arc::clone(&host_delivery),
            ),
            &scope,
        );
        host_gate.entered(1).await;
        let _freeze = scenario.hand_off(&host, 2).await;

        let replacement = scenario.replacement.wallet("wallet");
        let adopted_gate = Gate::closed();
        let adopted =
            WalletReminders::new(Arc::clone(&replacement), Some(Arc::clone(&adopted_gate)));
        let adopted_dispatcher = scenario.reminders(&adopted);
        let adopted_scope = scope.clone();
        let adopted_cycle = tokio::spawn(async move {
            adopted_dispatcher
                .drain_scope(&adopted_scope, hosting(2), at(DUE))
                .await
                .expect("REPLACEMENT's cycle")
        });
        adopted_gate.entered(1).await;
        let draft = match change {
            Change::Cancel => ReminderDraft::cancel(b"tick".as_slice()),
            Change::Reschedule => once(RESCHEDULED),
        };
        assert_eq!(
            changed(
                replacement
                    .handle_with_reminders::<Command, 0>(scenario.change(), &[draft])
                    .await
            ),
            3
        );

        adopted_gate.release.add_permits(1);
        let stale_report = joined(adopted_cycle).await;
        assert_eq!(
            (
                stale_report.adopted,
                stale_report.superseded,
                stale_report.consumed
            ),
            (1, 1, 0),
            "{change:?}: {stale_report:?}"
        );
        host_gate.release.add_permits(1);
        let host_report: Cycle = joined(host_cycle).await;
        assert_eq!(
            (host_report.uncertain, host_report.consumed),
            (1, 0),
            "{change:?}: {host_report:?}"
        );
        let [ReminderItemFailure::DeliveryFailed { cause, .. }] = host_report.failures.as_slice()
        else {
            panic!("{change:?}: HOST's stale delivery is reported: {host_report:?}");
        };
        assert_stale(cause);

        let fresh = WalletReminders::new(Arc::clone(&replacement), None);
        let report = scenario
            .reminders(&fresh)
            .drain_scope(&scope, hosting(2), at(RESCHEDULED))
            .await
            .expect("REPLACEMENT's later cycle");
        let expected = match change {
            Change::Cancel => (0, Vec::new()),
            Change::Reschedule => (1, vec![2]),
        };
        assert_eq!(
            (report.consumed, fresh.generations()),
            expected,
            "{change:?}: {report:?}"
        );
        assert_eq!(
            host_delivery.applied() + adopted.applied() + fresh.applied(),
            expected.0,
            "{change:?}"
        );
        drop((host, replacement));
        scenario.shut_down().await;
    }
}

impl PlannedScenario {
    /// An activated REPLACEMENT recipient and a durable route to it that settles on its commit.
    async fn recipient(&self) -> (Arc<Wallets>, OwnedOutboxRoute) {
        let recipient = self.replacement.wallet("recipient");
        let _activated = recipient.activate().await.expect("the recipient activates");
        let route = OwnedOutboxRoute::Durable {
            recipient: recipient.outbox_scope(),
            acknowledgement: PublicationAck::RecipientCommitted,
        };
        (recipient, route)
    }
}

/// One host's relay, publishing one intent at a time through `transport`.
fn relay(
    host: &PlannedHost,
    transport: &Arc<WalletTransport>,
) -> OutboxRelay<MnesisOutbox<Observed>, WalletTransport> {
    OutboxRelay::new(
        Arc::new(host.port.outbox()),
        Arc::clone(transport),
        OutboxRelayConfig::standard().with_max_in_flight(NonZeroUsize::MIN),
    )
}

/// `OUT-05`: an intent HOST was publishing at the transfer and one it committed before the freeze
/// are each applied once at the recipient. HOST's paused publication is deduplicated, its epoch-1
/// progress is fenced, and HOST's relay worker stops `EpochFenced` at epoch 2.
#[tokio::test]
async fn out05_intents_pending_at_the_cutover_are_applied_once_and_the_old_relay_is_fenced() {
    let scenario = PlannedScenario::boot_direct();
    let (recipient, route) = scenario.recipient().await;
    let host = scenario.host().wallet("wallet");
    let drafts = [b"publishing".as_slice(), b"ready".as_slice()]
        .map(|payload| OutboxDraft::new(route.clone(), payload));
    let committed = host
        .handle_with_outbox::<Command, 0>(scenario.change(), &drafts)
        .await;
    assert!(committed.is_ok(), "{committed:?}");
    let origin = host.outbox_scope();
    let now = OutboxTime::from_unix_millis(DUE);
    let gate = Gate::closed();
    let host_transport = WalletTransport::new(
        &recipient,
        Some(Arc::clone(&gate)),
        PublicationConfirmation::RecipientCommitted,
    );
    let host_relay = relay(scenario.host(), &host_transport);
    let worker = host_relay.spawn_origin(origin.clone(), hosting(1), FixedOutboxClock::new(now));
    gate.entered(1).await;
    let _freeze = scenario.hand_off(&host, 2).await;

    let transport = WalletTransport::new(
        &recipient,
        None,
        PublicationConfirmation::RecipientCommitted,
    );
    let replacement_relay = relay(&scenario.replacement, &transport);
    let adopted = replacement_relay
        .drain_origin(&origin, hosting(2), now)
        .await
        .expect("REPLACEMENT's cycle");
    assert_eq!(
        (adopted.published, adopted.retried, transport.applied()),
        (1, 1, 1),
        "REPLACEMENT publishes the ready intent and recovers the publishing one: {adopted:?}"
    );
    let published = replacement_relay
        .drain_origin(&origin, hosting(2), OutboxTime::from_unix_millis(RETRY))
        .await
        .expect("REPLACEMENT's retry cycle");
    assert_eq!(published.published, 1, "{published:?}");

    gate.release.add_permits(1);
    let stopped = timeout(DEADLINE, worker.close())
        .await
        .expect("HOST's worker stops")
        .expect("joined");
    assert_eq!(
        (&stopped.reason, stopped.cycles, stopped.published),
        (
            &OutboxShutdownReason::EpochFenced {
                observed: Some(hosting(2))
            },
            1,
            0
        ),
        "HOST's worker stops on its fenced cycle: {stopped:?}"
    );
    let next = host_relay
        .drain_origin(&origin, hosting(1), now)
        .await
        .expect("HOST's next cycle");
    assert_eq!(
        (next.fenced, next.fenced_by),
        (1, Some(Some(hosting(2)))),
        "{next:?}"
    );
    assert_eq!(
        (transport.applied(), host_transport.applied()),
        (2, 0),
        "each intent is applied once; HOST's late publication is deduplicated"
    );
    assert_eq!(scenario.events("recipient").await, 2);
    drop((host, recipient));
    scenario.shut_down().await;
}

/// `OUT-05`: the recipient committed HOST's epoch-1 publication, but its acknowledgement reaches
/// HOST only after the cutover. The late confirmation is fenced by epoch 2, and REPLACEMENT's
/// recovery republishes the intent into the recipient's deduplication.
#[tokio::test]
async fn out05_a_late_acknowledgement_after_the_cutover_is_fenced() {
    let scenario = PlannedScenario::boot_direct();
    let (recipient, route) = scenario.recipient().await;
    let host = scenario.host().wallet("wallet");
    let committed = host
        .handle_with_outbox::<Command, 0>(
            scenario.change(),
            &[OutboxDraft::new(route, b"acknowledged".as_slice())],
        )
        .await;
    assert!(committed.is_ok(), "{committed:?}");
    let origin = host.outbox_scope();
    let now = OutboxTime::from_unix_millis(DUE);
    let host_transport =
        WalletTransport::new(&recipient, None, PublicationConfirmation::TransportAccepted);
    let host_relay = relay(scenario.host(), &host_transport);
    let accepted = host_relay
        .drain_origin(&origin, hosting(1), now)
        .await
        .expect("HOST's cycle");
    assert_eq!(
        (accepted.awaiting, host_transport.applied()),
        (1, 1),
        "{accepted:?}"
    );
    let [stamp] = host_transport
        .attempts()
        .try_into()
        .unwrap_or_else(|attempts| panic!("HOST made one publication attempt: {attempts:?}"));
    let _freeze = scenario.hand_off(&host, 2).await;

    let late = host_relay
        .confirm_publication(
            &stamp,
            PublicationOutcome::Confirmed(PublicationConfirmation::RecipientCommitted),
            hosting(1),
            now,
        )
        .await
        .expect("the late acknowledgement answers");
    assert_eq!(
        (late.inspected, late.fenced, late.fenced_by, late.published),
        (0, 1, Some(Some(hosting(2))), 0),
        "{late:?}"
    );

    let transport = WalletTransport::new(
        &recipient,
        None,
        PublicationConfirmation::RecipientCommitted,
    );
    let replacement_relay = relay(&scenario.replacement, &transport);
    let recovered = replacement_relay
        .drain_origin(&origin, hosting(2), now)
        .await
        .expect("REPLACEMENT's cycle");
    assert_eq!(recovered.retried, 1, "{recovered:?}");
    let published = replacement_relay
        .drain_origin(&origin, hosting(2), OutboxTime::from_unix_millis(RETRY))
        .await
        .expect("REPLACEMENT's retry cycle");
    assert_eq!(published.published, 1, "{published:?}");
    assert_eq!(
        (host_transport.applied(), transport.applied()),
        (1, 0),
        "the recipient applies the intent once and deduplicates REPLACEMENT's republish"
    );
    assert_eq!(scenario.events("recipient").await, 1);
    drop((host, recipient));
    scenario.shut_down().await;
}
