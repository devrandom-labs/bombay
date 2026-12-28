use super::{ActorInterface, ApplicationLifecycle, ExternalActor, ExtractLocalEndpoint};
use crate::address::{ApplicationAddresses, MailAddr};
use crate::launch::launch_inert;
use crate::local::environment::{LocalResidual, RetirementResources};
use crate::observe;
use crate::{
    ActorExecutionOutcome, ActorFailureAssessment, ActorSpace, LedgerProtocol,
    RetirementAssessment, ShutdownLedger,
};
use behavior::{Become, BehaviorBase, MessageProtocol, Never, NoSends, Step, Stopped};
use behavior_actors::{Exit, ShutdownRejection, StopOnShutdown};
use bombay_engine::Completion;
use communication::Config;
use core::future::Future;
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::{Arc, Mutex};

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "Keep both joined incarnations and stale-view observations in one trace."
)]
async fn old_root_lifecycle_cannot_close_actual_same_address_replacement() {
    let actors = ActorSpace::<LedgerProtocol>::new();
    let address = MailAddr(541);
    let old_actions = Arc::new(Mutex::new(Vec::<Become<Never>>::new()));
    let recording = Arc::clone(&old_actions);
    let old = launch_inert(
        actors.clone(),
        Config::new(1),
        address,
        StopOnShutdown::new(ShutdownLedger {
            entries: vec![43],
            received: Vec::new(),
        }),
        move |actions| {
            assert!(actions.creates.is_empty());
            assert!(matches!(actions.sends.owned, NoSends));
            assert!(matches!(actions.sends.inner, NoSends));
            recording
                .lock()
                .expect("complete action observation")
                .push(actions.become_);
        },
    )
    .await
    .unwrap_or_else(|_| panic!("old root launch"));
    let (_old_report_publication, old_retirement) = observe::pair();
    let lifecycle = ApplicationLifecycle {
        root: old.actor.clone(),
        control: old.shutdown_control.clone(),
        retirement: old_retirement,
    };
    let repeated_lifecycle = lifecycle.clone();
    let accepted = lifecycle.shutdown();
    let repeated = repeated_lifecycle.shutdown();
    assert_eq!(accepted, Ok(()));
    assert_eq!(repeated, Err(ShutdownRejection::AlreadyStopping));
    let old_termination = lifecycle.termination().await;
    assert_eq!(old_termination, Ok(Exit::Normal));
    let (old_result, termination_notification) = old.task.finish().await;
    termination_notification.expect("the actual ordinary termination notification succeeded");
    let Ok(ActorExecutionOutcome::Completed {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                settlements,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                resources:
                    RetirementResources {
                        operation_failures,
                        descendant_report,
                        terminal_report,
                        retirement_failures,
                        ingress,
                        descendants,
                        activation_tasks,
                        capability_failures,
                        unread_owner_cancellation,
                    },
            },
        additional_failures,
        retirement_panics,
        completion,
    }) = old_result
    else {
        panic!("joined old root")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report.retirement(),
        RetirementAssessment::NotEstablished
    );
    assert_eq!(
        descendant_report.failures(),
        ActorFailureAssessment::Incomplete
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert_eq!(behavior.base().entries, [43]);
    assert_eq!(behavior.base().received.len(), 0);
    assert!(ingress.control.is_empty() && ingress.high.is_empty() && ingress.normal.is_empty());
    assert_eq!(descendants, ());
    assert!(activation_tasks.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(matches!(completion, Completion::Stopped));
    assert_eq!(settlements.len(), 1);
    assert!(settlements[0].creations.is_empty());
    assert!(matches!(settlements[0].sends.owned, NoSends));
    assert!(matches!(settlements[0].sends.inner, NoSends));
    assert!(matches!(settlements[0].become_, Step::Stop(_)));
    assert_eq!(
        *old_actions.lock().expect("old full actions"),
        [Step::Continue, Step::Stop(Stopped)]
    );
    let absent = actors.resolve(&address);
    assert!(absent.is_none());
    assert!(lifecycle.control.upgrade().is_none());
    let fresh_actions = Arc::new(Mutex::new(Vec::<Become<Never>>::new()));
    let recording = Arc::clone(&fresh_actions);
    let fresh = launch_inert(
        actors.clone(),
        Config::new(1),
        address,
        StopOnShutdown::new(ShutdownLedger {
            entries: vec![47],
            received: Vec::new(),
        }),
        move |actions| {
            assert!(actions.creates.is_empty());
            assert!(matches!(actions.sends.owned, NoSends));
            assert!(matches!(actions.sends.inner, NoSends));
            recording
                .lock()
                .expect("complete action observation")
                .push(actions.become_);
        },
    )
    .await
    .unwrap_or_else(|_| panic!("fresh root claim"));
    let (_fresh_report_publication, fresh_retirement) = observe::pair();
    let fresh_lifecycle = ApplicationLifecycle {
        root: fresh.actor.clone(),
        control: fresh.shutdown_control.clone(),
        retirement: fresh_retirement,
    };
    let old_request = lifecycle.shutdown();
    let replay = repeated_lifecycle.shutdown();
    assert_eq!(old_request, Err(ShutdownRejection::AlreadyStopped));
    assert_eq!(replay, Err(ShutdownRejection::AlreadyStopped));
    let mut fresh_termination = pin!(fresh_lifecycle.termination());
    let mut context = Context::from_waker(Waker::noop());
    let waiting = Future::poll(fresh_termination.as_mut(), &mut context);
    assert!(matches!(waiting, Poll::Pending));
    let values = vec![53, 59];
    let allocation = values.as_ptr();
    let delivered = fresh.actor.send_from(MailAddr(61), values).await;
    assert!(delivered.is_ok());
    let new_request = fresh_lifecycle.shutdown();
    assert_eq!(new_request, Ok(()));
    let stopped = fresh_termination.await;
    assert_eq!(stopped, Ok(Exit::Normal));
    let (retired, termination_notification) = fresh.task.finish().await;
    termination_notification.expect("the actual ordinary termination notification succeeded");
    let Ok(ActorExecutionOutcome::Completed {
        behavior,
        residual:
            LocalResidual::Retired {
                interpretation,
                source,
                settlements,
                received_interpretation,
                received_source,
                source_index,
                acquired_ingress,
                resources:
                    RetirementResources {
                        operation_failures,
                        descendant_report,
                        terminal_report,
                        retirement_failures,
                        ingress,
                        descendants,
                        activation_tasks,
                        capability_failures,
                        unread_owner_cancellation,
                    },
            },
        additional_failures,
        retirement_panics,
        completion,
    }) = retired
    else {
        panic!("whole joined replacement")
    };
    assert_eq!(operation_failures, ActorFailureAssessment::Incomplete);
    assert_eq!(
        descendant_report.retirement(),
        RetirementAssessment::NotEstablished
    );
    assert_eq!(
        descendant_report.failures(),
        ActorFailureAssessment::Incomplete
    );
    assert!(interpretation.is_none());
    assert!(source.is_none());
    assert!(received_interpretation.is_none());
    assert!(received_source.is_none());
    assert!(source_index.is_none());
    assert!(acquired_ingress.is_none());
    assert!(terminal_report.is_none());
    assert!(retirement_failures.is_empty());
    assert!(additional_failures.is_empty());
    assert!(retirement_panics.is_empty());
    assert_eq!(behavior.base().entries, [47]);
    assert!(activation_tasks.is_empty());
    assert!(capability_failures.is_empty());
    assert!(unread_owner_cancellation.is_none());
    assert!(matches!(completion, Completion::Stopped));
    assert_eq!(ingress.control.len(), 0);
    assert_eq!(descendants, ());
    let mut expected_actions = vec![Step::Continue; 1 + behavior.base().received.len()];
    expected_actions.push(Step::Stop(Stopped));
    assert_eq!(
        *fresh_actions.lock().expect("fresh full actions"),
        expected_actions
    );
    assert_eq!(ingress.high.len(), 0);
    let mut originals = behavior.base().received.iter().chain(ingress.normal.iter());
    let original = originals.next().expect("one admitted original user input");
    assert_eq!(original.from, MailAddr(61));
    assert_eq!(original.message, [53, 59]);
    assert_eq!(original.message.as_ptr(), allocation);
    assert!(originals.next().is_none());
    assert_ne!(settlements.len(), 0);
    let final_turn = settlements.len() - 1;
    for (turn, settlement) in settlements.into_iter().enumerate() {
        assert!(settlement.creations.is_empty());
        assert!(matches!(settlement.sends.owned, NoSends));
        assert!(matches!(settlement.sends.inner, NoSends));
        match settlement.become_ {
            Step::Continue => assert!(turn < final_turn),
            Step::Stop(_) => assert_eq!(turn, final_turn),
        }
    }
    let absent = actors.resolve(&address);
    assert!(absent.is_none());
    let fresh_replay = fresh_lifecycle.shutdown();
    assert_eq!(fresh_replay, Err(ShutdownRejection::AlreadyStopped));
    let old_replay = lifecycle.shutdown();
    assert_eq!(old_replay, Err(ShutdownRejection::AlreadyStopped));
}

#[test]
fn external_actor_drop_publishes_normal_termination_to_its_exact_recipient() {
    let allocations = ApplicationAddresses::new();
    let external = ExternalActor::<MessageProtocol<MailAddr, u64>>::establish(
        &allocations,
        crate::MailboxCapacity::default(),
    )
    .expect("the external actor is established");
    let address = external.address();
    let recipient = external.recipient().interpret(&mut ExtractLocalEndpoint);
    let description = format!("{external:?}");
    assert!(description.contains("ExternalActor"));
    assert!(description.contains(&format!("{address:?}")));

    drop(external);
    let terminal = recipient.termination_observation().try_get();
    assert_eq!(terminal, Some(Ok(Exit::Normal)));
}

#[tokio::test]
async fn external_customer_owns_admission_without_behavior_shutdown() {
    let interface = ActorInterface::new(
        (),
        ApplicationAddresses::new(),
        crate::MailboxCapacity::default(),
    );
    let mut external = interface
        .external::<LedgerProtocol>()
        .expect("real external endpoint");
    let endpoint = external.recipient().interpret(&mut ExtractLocalEndpoint);
    let values = vec![127, 131];
    let allocation = values.as_ptr();
    let accepted = endpoint.send_from(MailAddr(137), values).await;
    assert!(accepted.is_ok());
    external.close_admission();
    let values = vec![139, 149];
    let allocation_rejected = values.as_ptr();
    let rejected = endpoint.send_from(MailAddr(151), values).await;
    let original = rejected
        .expect_err("external owner closed admission")
        .into_message();
    assert_eq!(original, [139, 149]);
    assert_eq!(original.as_ptr(), allocation_rejected);
    let admitted = external
        .receive()
        .await
        .expect("exact admitted external message");
    assert_eq!(admitted.from, MailAddr(137));
    assert_eq!(admitted.message, [127, 131]);
    assert_eq!(admitted.message.as_ptr(), allocation);
    let exhausted = external.receive().await;
    assert!(exhausted.is_none());
    drop(external);
    let terminal = endpoint.termination().await;
    assert_eq!(terminal, Ok(Exit::Normal));
}
