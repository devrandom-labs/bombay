//! For learning native Entity installation: `Account` owns domain state,
//! `StopOnShutdown` owns lifecycle policy, Behavior owns typed actions, and
//! `bombay::App` owns hydration, stable identity, passivation,
//! command-triggered reactivation, and family shutdown. Reactivation is a
//! fresh incarnation after fenced retirement; it is not Behavior Actors'
//! explicit `StableProxy` worker-replacement policy.

mod application_support;

use application_support::{retired, retired_clean, within};
use core::future::{Future, poll_fn};
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Poll;
use std::panic::resume_unwind;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bombay::behavior::{MessageProtocol, Never};
use bombay::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, DrainStage,
    EntityActivationError, EntityCapacity, EntityDefinition, EntityId, EntityRetirementError,
    EntityRetirementFailure, EntityShutdown, FamilyRetirement, RetirementMode,
};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ActorRetirementReport, RetirementAssessment};
use tokio::task::JoinError;

const ACCOUNT_ID: u64 = 7;

/// The reply protocol of a caller that only sends.
type Silent = MessageProtocol<MailAddr, Never>;

struct Root;

#[bombay::actor(message = Never)]
impl Root {}

mod account {
    include!("accounts/account.rs");
}

use account::{Account, AccountCommand, FinalBalances};

enum RetirementDelivery {
    Stored,
    Held {
        entered: mpsc::SyncSender<()>,
        released: Mutex<mpsc::Receiver<()>>,
    },
    Panicked(Mutex<Option<Box<u64>>>),
}

/// One joined incarnation as its definition's `retired` callback received it.
struct JoinedRetirement {
    joined: Result<(), JoinError>,
    report: ActorRetirementReport,
}

/// Everything the definition's callbacks and destroyed accounts recorded.
#[derive(Clone, Default)]
struct Observed {
    retirements: Arc<Mutex<Vec<JoinedRetirement>>>,
    delivered: Arc<AtomicUsize>,
    destroyed: FinalBalances,
    unexpected: Arc<AtomicUsize>,
}

impl Observed {
    fn final_balances(&self) -> Vec<u64> {
        self.destroyed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Accounts {
    initial_balance: u64,
    delivery: RetirementDelivery,
    observed: Observed,
}

impl EntityDefinition for Accounts {
    type Id = u64;
    type Behavior = StopOnShutdown<Account>;
    type HydrationError = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn hydrate(&self, _: EntityId<Self::Id>) -> Result<Self::Behavior, Self::HydrationError> {
        Ok(Account {
            balance: self.initial_balance,
            destroyed: Arc::clone(&self.observed.destroyed),
        }
        .stop_on_shutdown())
    }

    fn activation_failed(
        &self,
        _: EntityId<Self::Id>,
        _: ActivationId,
        _: EntityActivationError<Self::HydrationError, Self::Behavior>,
    ) {
        self.observed.unexpected.fetch_add(1, Ordering::SeqCst);
    }

    fn admission_refused(&self, _: EntityId<Self::Id>, _: AdmissionFailure<AccountCommand>) {
        self.observed.unexpected.fetch_add(1, Ordering::SeqCst);
    }

    fn forced_retirement(&self, _: &EntityId<Self::Id>, _: ActivationId, _: DrainFailure) {
        self.observed.unexpected.fetch_add(1, Ordering::SeqCst);
    }

    fn retired(
        &self,
        _: &EntityId<Self::Id>,
        _: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        self.observed
            .retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(JoinedRetirement { joined, report });
        match &self.delivery {
            RetirementDelivery::Stored => {}
            RetirementDelivery::Held { entered, released } => {
                entered
                    .send(())
                    .expect("the retirement observer remains live");
                released
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .recv()
                    .expect("the test releases the actual retirement callback");
            }
            RetirementDelivery::Panicked(cause) => {
                let cause = cause
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .expect("this test owns one actual failing callback");
                resume_unwind(cause);
            }
        }
        self.observed.delivered.fetch_add(1, Ordering::SeqCst);
    }
}

fn capacity(hydrations: usize, residents: usize) -> EntityCapacity {
    EntityCapacity::new(
        NonZeroUsize::new(hydrations).expect("a non-zero hydration limit"),
        NonZeroUsize::new(residents).expect("a non-zero resident limit"),
    )
    .expect("valid entity capacity")
}

async fn started<D: EntityDefinition>(
    definition: D,
    capacity: EntityCapacity,
) -> RunningApp<(StopOnShutdown<Root>, ()), (DeclaredFamily<D>, ())> {
    within(
        App::new()
            .actor(Root.stop_on_shutdown())
            .entity_family(definition, DirectoryConfig::default(), capacity)
            .start(),
    )
    .await
    .expect("the account application starts")
}

/// The single registered root retired clean beside the family under test.
fn assert_root_retired(report: &ShutdownReport) {
    let [root] = report.actors() else {
        panic!("the application retires exactly its registered root");
    };
    assert_eq!(root.actor(), core::any::type_name::<StopOnShutdown<Root>>());
    assert_eq!(
        root.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        root.retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

fn family_evidence<D: EntityDefinition>(report: &ShutdownReport) -> &FamilyRetirement<D::Id> {
    let [family] = report.families() else {
        panic!("the application retires exactly its one declared family");
    };
    family
        .evidence::<D>()
        .expect("the family evidence is typed by its definition")
}

#[tokio::test]
async fn accounts_passivate_reactivate_and_preserve_complete_retirement() {
    let observed = Observed::default();
    let definition = Accounts {
        initial_balance: 0,
        delivery: RetirementDelivery::Stored,
        observed: observed.clone(),
    };
    let app = started(definition, capacity(2, 32)).await;
    let accounts = app.entities::<Accounts, _>();
    let account = accounts.entity(ACCOUNT_ID);
    let caller = app.external::<Silent>().expect("the caller is established");

    caller
        .send(&account, AccountCommand::Deposit(40))
        .await
        .expect("the first incarnation accepts its command");
    let retirement = accounts.retire_entity(&ACCOUNT_ID).await;
    assert_eq!(retirement, Ok(RetirementMode::Graceful));
    caller
        .send(&account, AccountCommand::Deposit(2))
        .await
        .expect("the same stable reference activates a replacement");

    let report = retired_clean(app).await;
    assert_root_retired(&report);
    let family = family_evidence::<Accounts>(&report);
    assert!(family.disposal_failure().is_none());
    let EntityShutdown::Settled {
        represented,
        entities,
    } = family.shutdown()
    else {
        panic!("application family must settle");
    };
    assert_eq!(*represented, 1);
    assert_eq!(entities, &vec![EntityId::new(ACCOUNT_ID)]);
    assert_eq!(family.metrics().activations, 2);
    assert_eq!(family.metrics().residents, 0);
    assert_eq!(observed.unexpected.load(Ordering::SeqCst), 0);
    assert_retirements(&observed);
    assert_eq!(observed.delivered.load(Ordering::SeqCst), 2);
}

/// Both fenced incarnations joined clean, and each was destroyed holding
/// exactly its own deposits.
fn assert_retirements(observed: &Observed) {
    let retirements = observed
        .retirements
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    assert_eq!(retirements.len(), 2);
    for JoinedRetirement { joined, report } in retirements.iter() {
        assert!(
            joined.is_ok(),
            "each fenced account incarnation joins: {joined:?}"
        );
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    }
    assert_eq!(observed.final_balances(), [40, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn entity_retirement_waits_for_callback_and_preserves_independent_observers() {
    let (entered, entering) = mpsc::sync_channel(4);
    let (release, released) = mpsc::sync_channel(4);
    let observed = Observed::default();
    let definition = Accounts {
        initial_balance: 0,
        delivery: RetirementDelivery::Held {
            entered,
            released: Mutex::new(released),
        },
        observed: observed.clone(),
    };
    let app = started(definition, capacity(2, 32)).await;
    let accounts = app.entities::<Accounts, _>();
    let first = accounts.entity(ACCOUNT_ID);
    let other = accounts.entity(8);
    let caller = app.external::<Silent>().expect("the caller is established");

    caller
        .send(&first, AccountCommand::Deposit(40))
        .await
        .expect("first deposit");
    caller
        .send(&other, AccountCommand::Deposit(3))
        .await
        .expect("other deposit");
    {
        let mut first_wait = pin!(accounts.retire_entity(&ACCOUNT_ID));
        poll_fn(|cx| {
            let status = first_wait.as_mut().poll(cx);
            assert!(matches!(status, Poll::Pending));
            Poll::Ready(())
        })
        .await;
        entering
            .recv_timeout(Duration::from_secs(2))
            .expect("the actual retirement callback begins");
        let mut second_wait = pin!(accounts.retire_entity(&ACCOUNT_ID));
        poll_fn(|cx| {
            let status = second_wait.as_mut().poll(cx);
            assert!(matches!(status, Poll::Pending));
            let first_status = first_wait.as_mut().poll(cx);
            assert!(matches!(first_status, Poll::Pending));
            Poll::Ready(())
        })
        .await;
        {
            let mut cancelled_wait = pin!(accounts.retire_entity(&ACCOUNT_ID));
            poll_fn(|cx| {
                let status = cancelled_wait.as_mut().poll(cx);
                assert!(matches!(status, Poll::Pending));
                Poll::Ready(())
            })
            .await;
        }
        release.send(()).expect("the callback is released");
        let first_mode = first_wait.await;
        let second_mode = second_wait.await;
        assert_eq!(first_mode, Ok(RetirementMode::Graceful));
        assert_eq!(second_mode, first_mode);
    }
    let absent = accounts.retire_entity(&ACCOUNT_ID).await;
    assert_eq!(absent, Err(EntityRetirementError::NotActive));
    caller
        .send(&other, AccountCommand::Deposit(4))
        .await
        .expect("the unrelated incarnation remains live");
    release
        .send(())
        .expect("release the unrelated account's eventual retirement");

    let report = retired_clean(app).await;
    assert_root_retired(&report);
    assert!(matches!(
        family_evidence::<Accounts>(&report).shutdown(),
        EntityShutdown::Settled { represented: 1, .. }
    ));
    assert_eq!(observed.final_balances(), [40, 7]);
}

#[tokio::test]
async fn entity_retirement_keeps_callback_failure_in_the_family_outcome() {
    let cause = Box::new(571_u64);
    let allocation = ptr::from_ref(cause.as_ref()).cast::<()>();
    let definition = Accounts {
        initial_balance: 0,
        delivery: RetirementDelivery::Panicked(Mutex::new(Some(cause))),
        observed: Observed::default(),
    };
    let app = started(definition, capacity(1, 2)).await;
    let accounts = app.entities::<Accounts, _>();
    let caller = app.external::<Silent>().expect("the caller is established");

    caller
        .send(&accounts.entity(ACCOUNT_ID), AccountCommand::Deposit(40))
        .await
        .expect("deposit");
    let mode = accounts.retire_entity(&ACCOUNT_ID).await;
    assert_eq!(mode, Ok(RetirementMode::Graceful));

    let report = retired(app).await;
    assert_root_retired(&report);
    let [family] = report.families() else {
        panic!("the application retires exactly its one declared family");
    };
    assert_eq!(
        family.retirement().retirement(),
        RetirementAssessment::NotEstablished
    );
    assert_eq!(
        family.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
    let EntityShutdown::Unsettled {
        represented,
        entities,
        failures,
    } = family_evidence::<Accounts>(&report).shutdown()
    else {
        panic!("the original callback failure must remain acquired");
    };
    assert_eq!(*represented, 0);
    assert!(failures.is_empty());
    assert_eq!(entities.len(), 1);
    let (id, disposition, original_failures) = &entities[0];
    assert_eq!(id, &EntityId::new(ACCOUNT_ID));
    assert_eq!(disposition, &Ok(()));
    assert_eq!(original_failures.len(), 1);
    let (
        _,
        mode,
        EntityRetirementFailure::RetirementPanicked {
            retired,
            termination_notification,
        },
    ) = &original_failures[0]
    else {
        panic!("the exact callback cause must remain independent of completion");
    };
    assert_eq!(*mode, RetirementMode::Graceful);
    assert_eq!(ptr::from_ref(retired.as_ref()).cast::<()>(), allocation);
    assert!(termination_notification.is_ok());
}

#[tokio::test]
async fn entity_retirement_preserves_the_forced_fence_reason() {
    let observed = Observed::default();
    let definition = Accounts {
        initial_balance: u64::MAX,
        delivery: RetirementDelivery::Stored,
        observed: observed.clone(),
    };
    let app = started(definition, capacity(1, 2)).await;
    let accounts = app.entities::<Accounts, _>();
    let caller = app.external::<Silent>().expect("the caller is established");

    caller
        .send(&accounts.entity(ACCOUNT_ID), AccountCommand::Deposit(1))
        .await
        .expect("the exact command is admitted");
    let mode = accounts
        .retire_entity(&ACCOUNT_ID)
        .await
        .expect("the actual incarnation ends");
    let RetirementMode::Forced(reason) = mode else {
        panic!("an unacknowledged fence cannot be graceful");
    };
    assert_eq!(reason.outstanding_reservations, 0);
    assert!(matches!(
        reason.stage,
        DrainStage::FenceEnqueue | DrainStage::FenceAcknowledgement
    ));

    let report = retired_clean(app).await;
    assert_root_retired(&report);
    assert!(matches!(
        family_evidence::<Accounts>(&report).shutdown(),
        EntityShutdown::Settled { represented: 0, .. }
    ));
    let retirements = observed
        .retirements
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let [JoinedRetirement { joined, report }] = retirements.as_slice() else {
        panic!("exactly the one failed incarnation retires");
    };
    assert!(
        joined.is_ok(),
        "the caught transition panic leaves the task joinable: {joined:?}"
    );
    assert_eq!(report.failures(), ActorFailureAssessment::FailuresFound);
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(observed.final_balances(), [u64::MAX]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reactivated_entity_cannot_reuse_the_previous_retirement_fact() {
    let (entered, entering) = mpsc::sync_channel(2);
    let (release, released) = mpsc::sync_channel(2);
    let observed = Observed::default();
    let definition = Accounts {
        initial_balance: 0,
        delivery: RetirementDelivery::Held {
            entered,
            released: Mutex::new(released),
        },
        observed: observed.clone(),
    };
    let app = started(definition, capacity(1, 2)).await;
    let accounts = app.entities::<Accounts, _>();
    let account = accounts.entity(ACCOUNT_ID);
    let caller = app.external::<Silent>().expect("the caller is established");

    for amount in [40, 2] {
        caller
            .send(&account, AccountCommand::Deposit(amount))
            .await
            .expect("the actual incarnation accepts its command");
        let mut waiting = pin!(accounts.retire_entity(&ACCOUNT_ID));
        poll_fn(|cx| {
            let status = waiting.as_mut().poll(cx);
            assert!(matches!(status, Poll::Pending));
            Poll::Ready(())
        })
        .await;
        entering
            .recv_timeout(Duration::from_secs(2))
            .expect("this incarnation's actual callback begins");
        poll_fn(|cx| {
            let status = waiting.as_mut().poll(cx);
            assert!(matches!(status, Poll::Pending));
            Poll::Ready(())
        })
        .await;
        release.send(()).expect("release this exact retirement");
        let mode = waiting.await;
        assert_eq!(mode, Ok(RetirementMode::Graceful));
    }

    let report = retired_clean(app).await;
    assert_root_retired(&report);
    assert!(matches!(
        family_evidence::<Accounts>(&report).shutdown(),
        EntityShutdown::Settled { represented: 0, entities } if entities.is_empty()
    ));
    assert_eq!(observed.final_balances(), [40, 2]);
}

mod account_reports {
    include!("accounts/reporting_accounts.rs");

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::application_support::retired_clean;
        use crate::{ACCOUNT_ID, Silent, assert_root_retired, capacity, family_evidence, started};
        use bombay::behavior::{AllocationRejection, BehaviorBase};
        use bombay::entity::{DrainStage, EntityShutdown, Refusal, RetirementMode};
        use bombay::{ActorFailureAssessment, RetirementAssessment};
        use core::num::NonZeroU64;

        #[test]
        fn callbacks_retain_complete_account_values_instead_of_counting_and_discarding_them() {
            let reports = Arc::new(Mutex::new(Vec::new()));
            let definition = Accounts {
                reports: Arc::clone(&reports),
                destroyed: FinalBalances::default(),
            };
            let attempt =
                ActivationId::new(NonZeroU64::new(17).expect("the protocol attempt is nonzero"));
            definition.activation_failed(
                EntityId::new(73),
                attempt,
                EntityActivationError::AllocationRejected {
                    behavior: Account {
                        balance: 431,
                        destroyed: FinalBalances::default(),
                    }
                    .stop_on_shutdown(),
                    reason: AllocationRejection::Exhausted,
                },
            );
            definition.admission_refused(
                EntityId::new(74),
                AdmissionFailure::Refused {
                    command: AccountCommand::Deposit(57),
                    reason: Refusal::Draining,
                },
            );
            let reason = DrainFailure {
                stage: DrainStage::Reservations,
                outstanding_reservations: 3,
            };
            definition.forced_retirement(&EntityId::new(75), attempt, reason);
            let reports = reports.lock().unwrap_or_else(PoisonError::into_inner);
            let [
                AccountReport::Startup {
                    id,
                    attempt: returned,
                    failure:
                        EntityActivationError::AllocationRejected {
                            behavior,
                            reason: rejection,
                        },
                },
                AccountReport::Admission {
                    id: rejected_id,
                    rejection:
                        AdmissionFailure::Refused {
                            command: AccountCommand::Deposit(amount),
                            reason: refusal,
                        },
                },
                AccountReport::Drain {
                    id: drained_id,
                    attempt: drained_attempt,
                    reason: drained,
                },
            ] = reports.as_slice()
            else {
                panic!("all complete callback inputs must remain owned in order");
            };
            assert_eq!(id, &EntityId::new(73));
            assert_eq!(*returned, attempt);
            assert_eq!(behavior.base().balance, 431);
            assert_eq!(rejection, &AllocationRejection::Exhausted);
            assert_eq!(rejected_id, &EntityId::new(74));
            assert_eq!(*amount, 57);
            assert_eq!(*refusal, Refusal::Draining);
            assert_eq!(drained_id, &EntityId::new(75));
            assert_eq!(*drained_attempt, attempt);
            assert_eq!(*drained, reason);
        }

        #[tokio::test]
        async fn native_account_reports_preserve_both_retired_incarnations() {
            let reports = Arc::new(Mutex::new(Vec::new()));
            let destroyed = FinalBalances::default();
            let definition = Accounts {
                reports: Arc::clone(&reports),
                destroyed: Arc::clone(&destroyed),
            };
            let app = started(definition, capacity(2, 32)).await;
            let accounts = app.entities::<Accounts, _>();
            let account = accounts.entity(ACCOUNT_ID);
            let caller = app.external::<Silent>().expect("the caller is established");

            caller
                .send(&account, AccountCommand::Deposit(40))
                .await
                .expect("first deposit admitted");
            let mode = accounts.retire_entity(&ACCOUNT_ID).await;
            assert_eq!(mode, Ok(RetirementMode::Graceful));
            caller
                .send(&account, AccountCommand::Deposit(2))
                .await
                .expect("fresh incarnation admits deposit");

            let report = retired_clean(app).await;
            assert_root_retired(&report);
            let family = family_evidence::<Accounts>(&report);
            assert!(family.disposal_failure().is_none());
            assert_eq!(family.metrics().activations, 2);
            assert_eq!(family.metrics().residents, 0);
            let EntityShutdown::Settled {
                represented,
                entities,
            } = family.shutdown()
            else {
                panic!("the actual family must settle");
            };
            assert_eq!(*represented, 1);
            assert_eq!(entities, &vec![EntityId::new(ACCOUNT_ID)]);
            let records = reports.lock().unwrap_or_else(PoisonError::into_inner);
            let [
                AccountReport::Retirement {
                    id: first_id,
                    attempt: first_attempt,
                    joined: first,
                    report: first_report,
                },
                AccountReport::Retirement {
                    id: second_id,
                    attempt: second_attempt,
                    joined: second,
                    report: second_report,
                },
            ] = records.as_slice()
            else {
                panic!("both complete native retirements must reach the actual policy");
            };
            assert_eq!(first_id, &EntityId::new(ACCOUNT_ID));
            assert_eq!(second_id, first_id);
            assert_ne!(first_attempt, second_attempt);
            assert!(first.is_ok(), "first native join succeeds: {first:?}");
            assert!(second.is_ok(), "second native join succeeds: {second:?}");
            let final_balances = destroyed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            assert_eq!(final_balances, [40, 2]);
            for report in [first_report, second_report] {
                assert_eq!(report.retirement(), RetirementAssessment::Established);
                assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
            }
        }
    }
}
