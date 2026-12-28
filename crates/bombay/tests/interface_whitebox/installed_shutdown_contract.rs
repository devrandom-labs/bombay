use behavior::{BehaviorBase, Ingress, NoSends, Step, Stopped};
use behavior_actors::StopOnShutdown;
use bombay_engine::Completion;
use communication::{Config, Drained};
use std::mem;
use std::panic::resume_unwind;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::NoChildBindings;
use crate::capabilities::{
    ActionInterpreter, ApplicationCapabilities, ApplicationCapabilityInputs, NoParent,
};
use crate::launch::spawn_root_with;
use crate::local::endpoint::request_actor_shutdown;
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::{
    ActorExecutionOutcome, ActorFailureAssessment, ActorRetirementReport, ActorSpace,
    LedgerProtocol, MailboxCapacity, RetirementAssessment, ShutdownLedger,
};

enum LedgerSpaceDisposal {
    Return,
    #[expect(
        clippy::redundant_allocation,
        reason = "Box is the original panic carrier; Arc separately proves cause lifetime without opening or reboxing the native payload"
    )]
    Unwind(Box<Arc<Vec<u64>>>),
}

struct RetiringLedgerSpace {
    disposal: LedgerSpaceDisposal,
    retired_spaces: Arc<AtomicUsize>,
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
    reason = "one actual root proves actual host disposal, its independent report axis and complete native custody"
)]
async fn root_retirement_keeps_the_host_disposal_cause_beside_complete_native_custody() {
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
        let host = Arc::new(RetiringLedgerSpace {
            disposal,
            retired_spaces: Arc::clone(&retired_spaces),
        });
        let root = spawn_root_with(
            actors.clone(),
            Config::new(MailboxCapacity::default().get()),
            MailAddr::APPLICATION_ROOT,
            StopOnShutdown::new(ShutdownLedger {
                entries: payload,
                received: Vec::new(),
            }),
            move |control, terminal_reports, timers, observations| {
                ActionInterpreter::new(ApplicationCapabilities::<
                    StopOnShutdown<ShutdownLedger>,
                    RetiringLedgerSpace,
                    NoParent,
                    NoChildBindings,
                >::new_with_bindings(
                    ApplicationCapabilityInputs {
                        address: MailAddr::APPLICATION_ROOT,
                        actor_spaces: host,
                        allocations: ApplicationAddresses::new(),
                        mailbox_capacity: MailboxCapacity::default(),
                        control,
                        timers,
                        observations,
                        terminal_reports,
                    },
                    NoChildBindings,
                ))
            },
        )
        .await
        .unwrap_or_else(|_| panic!("the exact root is activated"));
        assert_eq!(retired_spaces.load(Ordering::SeqCst), 0);
        let control = root
            .shutdown_control
            .upgrade()
            .expect("the root control is live");
        let requested = request_actor_shutdown(&root.actor, &control, Ingress::new());
        requested.expect("the exact root accepts its first stop request");
        drop(control);
        let (native, notification) = root.task.finish().await;
        assert_eq!(retired_spaces.load(Ordering::SeqCst), 1);
        let report = ActorRetirementReport::from_joined(&native, &notification);
        assert_eq!(report.retirement(), RetirementAssessment::Established);
        assert_eq!(report.failures(), expected_failures);
        notification.expect("ordinary termination succeeded");
        let missing = actors.resolve(&MailAddr::APPLICATION_ROOT);
        assert!(missing.is_none());
        let Ok(ActorExecutionOutcome::Completed {
            behavior,
            residual:
                LocalResidual::Retired {
                    interpretation: None,
                    source: None,
                    settlements,
                    received_interpretation: None,
                    received_source: None,
                    source_index: None,
                    acquired_ingress: None,
                    resources:
                        RetirementResources {
                            ingress:
                                Drained {
                                    control,
                                    high,
                                    normal,
                                },
                            descendants: (),
                            descendant_report,
                            capability_failures,
                            terminal_report: None,
                            retirement_failures,
                            unread_owner_cancellation: None,
                            ..
                        },
                },
            additional_failures,
            retirement_panics,
            completion: Completion::Stopped,
        }) = native
        else {
            panic!("the exact stopped native root and all of its lanes survive");
        };
        assert_eq!(behavior.base().entries, [157, 163]);
        assert_eq!(behavior.base().entries.as_ptr(), allocation);
        assert_eq!(behavior.base().received.len(), 0);
        assert!(control.is_empty() && high.is_empty() && normal.is_empty());
        assert_eq!(
            descendant_report,
            ActorRetirementReport::new(
                RetirementAssessment::Established,
                ActorFailureAssessment::NoFailuresFound,
            )
        );
        assert!(capability_failures.is_empty());
        assert!(additional_failures.is_empty());
        assert!(retirement_panics.is_empty());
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
