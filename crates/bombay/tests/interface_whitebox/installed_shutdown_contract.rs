use crate::RetirementOutcome;
use behavior::{BehaviorBase, Never, NoSends, Step, Stopped};
use behavior_actors::StopOnShutdown;
use bombay::RootRetirement;
use bombay_engine::Completion;
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::mem;
use std::panic::{panic_any, resume_unwind};
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;

use crate::ActorSpace;

use crate::address::MailAddr;
use crate::application::{Application, ApplicationParts, WorkOutcome};

use crate::terminal::{
    ActorCustody, ActorFailureAssessment, ActorRetirement, RetirementAssessment,
    RetirementNotificationError,
};
use crate::topology::{ApplicationTopology, Hosts, RootRegistration};
use tokio::sync::oneshot;
use tokio::time::{Duration, timeout};

use crate::{LedgerProtocol, NativeHost, Runtime, ShutdownLedger};
enum LedgerSpaceDisposal {
    Return,
    #[expect(
        clippy::redundant_allocation,
        reason = "Box is the original panic carrier; Arc separately proves cause lifetime without opening or reboxing the native payload"
    )]
    Unwind(Box<Arc<Vec<u64>>>),
}

struct RetiringLedgerSpace {
    actors: ActorSpace<LedgerProtocol>,
    disposal: LedgerSpaceDisposal,
    retired_spaces: Arc<AtomicUsize>,
}

impl NativeHost for RetiringLedgerSpace {
    type Runtime = Runtime;
    fn runtime(&self) -> &Self::Runtime {
        const RUNTIME: Runtime = Runtime::new();
        &RUNTIME
    }
}

impl Hosts<LedgerProtocol> for RetiringLedgerSpace {
    fn space(&self) -> &ActorSpace<LedgerProtocol> {
        &self.actors
    }
}

impl RootRegistration<LedgerProtocol> for RetiringLedgerSpace {
    fn root_space(&self) -> &ActorSpace<LedgerProtocol> {
        &self.actors
    }
}

impl ApplicationTopology<StopOnShutdown<ShutdownLedger>, ()> for RetiringLedgerSpace {
    type Descendants = Never;
}

impl Drop for RetiringLedgerSpace {
    fn drop(&mut self) {
        self.retired_spaces.fetch_add(1, Ordering::SeqCst);
        match mem::replace(&mut self.disposal, LedgerSpaceDisposal::Return) {
            LedgerSpaceDisposal::Return => {}
            LedgerSpaceDisposal::Unwind(payload) => resume_unwind(payload),
        }
    }
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one public Application controller proves independent report axes, actual space disposal, work barriers and complete native custody"
)]
async fn root_retirement_report_is_available_before_application_work_finishes() {
    for disposal in [
        LedgerSpaceDisposal::Return,
        LedgerSpaceDisposal::Unwind(Box::new(Arc::new(vec![167, 173]))),
    ] {
        let expected_cause = match &disposal {
            LedgerSpaceDisposal::Return => None,
            LedgerSpaceDisposal::Unwind(payload) => Some((
                Arc::downgrade(payload.as_ref()),
                ptr::from_ref(payload.as_ref()).cast::<()>(),
            )),
        };
        let expected_failures = match &expected_cause {
            None => ActorFailureAssessment::NoFailuresFound,
            Some(_) => ActorFailureAssessment::FailuresFound,
        };
        let actors = ActorSpace::<LedgerProtocol>::new();
        let retired_spaces = Arc::new(AtomicUsize::new(0));
        let payload = vec![157, 163];
        let allocation = payload.as_ptr();
        let (report_publication, report_received) = oneshot::channel();
        let (release_work, work_released) = oneshot::channel();
        let (execution, receiving) = Application::with_topology(
            StopOnShutdown::new(ShutdownLedger {
                entries: payload,
                received: Vec::new(),
            }),
            RetiringLedgerSpace {
                actors: actors.clone(),
                disposal,
                retired_spaces: Arc::clone(&retired_spaces),
            },
        )
        .execute_with(move |application| async move {
            let lifecycle = application.lifecycle();
            {
                let mut cancelled = pin!(application.retirement());
                let mut context = Context::from_waker(Waker::noop());
                let pending = Future::poll(cancelled.as_mut(), &mut context);
                assert!(matches!(pending, Poll::Pending));
            }
            let independent = lifecycle.clone();
            let requested = lifecycle.shutdown();
            requested.expect("the exact root accepts its first stop request");
            let report = application.retirement().await;
            let independently_observed = independent.retirement().await;
            assert_eq!(independently_observed, report);
            let published = report_publication.send(report);
            published.expect("the independent work observer remains present");
            work_released
                .await
                .expect("work has its explicit outside release");
            report
        })
        .unwrap_or_else(|_| panic!("the public application uses the entered executor"));
        let mut execution = pin!(execution);
        let report = timeout(Duration::from_secs(10), async {
            tokio::select! {
                report = report_received => report.expect("work acquired the actual joined report"),
                () = &mut execution => panic!("work cannot finish before its outside release"),
            }
        })
        .await
        .expect("joined report must be available without the work-completion barrier");
        assert_eq!(retired_spaces.load(Ordering::SeqCst), 1);
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), expected_failures);
        let missing = actors.resolve(&MailAddr::APPLICATION_ROOT);
        assert!(missing.is_none());
        let mut receiving = pin!(receiving);
        let mut context = Context::from_waker(Waker::noop());
        let pending_receiving = Future::poll(receiving.as_mut(), &mut context);
        assert!(matches!(pending_receiving, Poll::Pending));
        let released = release_work.send(());
        released.expect("the report did not finish or cancel application work");
        execution.await;
        let ApplicationParts {
            disposition: work,
            root_report: _root_report,
            root: native,
            notifications,
            families: (),
        } = receiving.await.into_parts();
        let WorkOutcome::Completed {
            output,
            cleanup: Ok(()),
        } = work
        else {
            panic!("the actual caller-local work and cleanup finish independently");
        };
        assert_eq!(output, report);
        let notifications = notifications.expect("both original notification results are retained");
        notifications
            .termination
            .expect("ordinary termination succeeded");
        notifications
            .retirement
            .expect("joined-report publication succeeded");
        let RootRetirement {
            origin,
            retirement: native,
        } = native.expect("the native root result remains independently retained");
        assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
        let ActorRetirement::Retained {
            custody:
                ActorCustody {
                    behavior,
                    control,
                    user,
                    descendants,
                    child_failures,
                    capability_failures,
                    additional_failures,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                    retirement_failures,
                    terminal_report: None,
                    unread_owner_cancellation: None,
                },
            outcome:
                RetirementOutcome::Completed {
                    completion: Completion::Stopped,
                    interpretation: None,
                    source: None,
                    settlements,
                },
        } = native
        else {
            panic!("the exact stopped native root and all of its lanes survive");
        };
        assert_eq!(behavior.base().entries, [157, 163]);
        assert_eq!(behavior.base().entries.as_ptr(), allocation);
        assert_eq!(behavior.base().received.len(), 0);
        assert!(control.is_empty() && user.is_empty());
        assert_eq!(descendants.len(), 0);
        assert_eq!(child_failures, []);
        assert!(capability_failures.is_empty());
        assert!(additional_failures.is_empty());
        match expected_cause {
            None => assert!(retirement_failures.is_empty()),
            Some((original_cause, allocation)) => {
                assert_eq!(original_cause.strong_count(), 1);
                assert_eq!(retirement_failures.len(), 1);
                let payload = retirement_failures
                    .into_iter()
                    .next()
                    .expect("the exact capability disposal cause remains native");
                assert_eq!(ptr::from_ref(payload.as_ref()).cast::<()>(), allocation);
                drop(payload);
                assert_eq!(original_cause.strong_count(), 0);
            }
        }
        assert_eq!(settlements.len(), 1);
        let settlement = settlements
            .into_iter()
            .next()
            .expect("one actual stop settlement");
        assert!(settlement.creations.is_empty());
        assert!(matches!(settlement.sends.owned, NoSends));
        assert!(matches!(settlement.sends.inner, NoSends));
        assert!(matches!(settlement.become_, Step::Stop(Stopped)));
    }
}

struct RetirementObserver {
    failure: Mutex<Option<Arc<Vec<u64>>>>,
    application_work: Waker,
}

impl Wake for RetirementObserver {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Ensure the real work can inspect the already committed fact even
        // when this independently registered observer panics during wake.
        self.application_work.wake_by_ref();
        let failure = self
            .failure
            .lock()
            .expect("the observer owns its original panic")
            .take();
        panic_any(failure.expect("the observer panics once with its original allocation"));
    }
}

#[tokio::test]
async fn root_report_notification_fault_retains_native_result_and_committed_report() {
    let actors = ActorSpace::<LedgerProtocol>::new();
    let failure = Arc::new(vec![167_u64, 173]);
    let retained_failure = Arc::downgrade(&failure);
    let values = vec![179, 181];
    let allocation = values.as_ptr();
    let (execution, receiving) = Application::with_topology(
        StopOnShutdown::new(ShutdownLedger {
            entries: values,
            received: Vec::new(),
        }),
        actors.clone(),
    )
    .execute_with(move |application| async move {
        let lifecycle = application.lifecycle();
        let mut observer = pin!(application.retirement());
        poll_fn(|context| {
            let observer_waker = Waker::from(Arc::new(RetirementObserver {
                failure: Mutex::new(Some(Arc::clone(&failure))),
                application_work: context.waker().clone(),
            }));
            let mut observer_context = Context::from_waker(&observer_waker);
            let pending = Future::poll(observer.as_mut(), &mut observer_context);
            assert!(matches!(pending, Poll::Pending));
            Poll::Ready(())
        })
        .await;
        drop(failure);
        let stopped = lifecycle.shutdown();
        stopped.expect("the actual root accepts shutdown");
        let report = application.retirement().await;
        let independently_observed = observer.await;
        assert_eq!(report, independently_observed);
        report
    })
    .unwrap_or_else(|_| panic!("the public application uses the entered executor"));
    let (
        (),
        ApplicationParts {
            disposition: work,
            root_report: _root_report,
            root: native,
            notifications,
            families: (),
        },
    ) = timeout(Duration::from_secs(10), async {
        tokio::join!(execution, async { receiving.await.into_parts() })
    })
    .await
    .expect("a report observer panic cannot lose the actor result or stall cleanup");
    let WorkOutcome::Completed {
        output: report,
        cleanup: Ok(()),
    } = work
    else {
        panic!("work observes the committed report and actual cleanup finishes");
    };
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    // The notification fault occurs after this immutable actor snapshot.
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    let notifications = notifications.expect("the complete notification product is retained");
    notifications
        .termination
        .expect("ordinary termination succeeded independently");
    let Err(RetirementNotificationError::Panicked { payload }) = notifications.retirement else {
        panic!("the original report observer panic has its own receipt");
    };
    assert_eq!(retained_failure.strong_count(), 1);
    let RootRetirement {
        retirement: native, ..
    } = native.expect("the complete native root survives report notification");
    let ActorRetirement::Retained {
        custody: ActorCustody { behavior, .. },
        outcome:
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            },
    } = native
    else {
        panic!("the native stopped actor retains its original state");
    };
    assert_eq!(behavior.base().entries, [179, 181]);
    assert_eq!(behavior.base().entries.as_ptr(), allocation);
    let missing = actors.resolve(&MailAddr::APPLICATION_ROOT);
    assert!(missing.is_none());
    drop(payload);
    assert_eq!(retained_failure.strong_count(), 0);
}
