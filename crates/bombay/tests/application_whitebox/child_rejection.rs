use crate::actors::ActorExt;
use crate::address::ApplicationAddresses;
use crate::behavior::{
    Actions, AllocationRejection, BehaviorActed, BehaviorBase, ChildCreationOutcome, CreateChild,
    CreationKind, CreationRejection, CreationSequence, CreationSettlement, Creations,
    ItemSettlement, Never, SettledItem, Step, Stopped,
};
use crate::lifecycle::StopOnShutdown;
use crate::{
    ActorCustody, ActorNotificationReceipts, ActorRetirement, Application, ApplicationParts,
    ApplicationScope, CompletedWork, Completion, MailAddr, RetirementOutcome, SettlementFailure,
    WorkOutcome,
};
use bombay::RootRetirement;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::oneshot::error::RecvError;

struct RefusedWorker {
    payload: Box<[u8]>,
}
#[derive(Debug, PartialEq)]
enum WorkerError {
    InitializationRefused,
}
#[crate::actor(message = Never, error = WorkerError)]
impl RefusedWorker {
    #[expect(
        clippy::unused_self,
        reason = "the actor initialization contract borrows the original definition even when its policy always refuses"
    )]
    fn init(&mut self) -> BehaviorActed<Self> {
        Err(WorkerError::InitializationRefused)
    }
}
struct Parent {
    child: Option<CreateChild<crate::MailAddr, StopOnShutdown<RefusedWorker>>>,
}
#[derive(Debug)]
enum ParentError {
    ChildAlreadyTransferred,
}
#[crate::actor(message = Never, error = ParentError, births = { worker: StopOnShutdown<RefusedWorker> }, creation_settlements = retain_for_retirement)]
impl Parent {
    fn init(&mut self) -> BehaviorActed<Self> {
        let child = self
            .child
            .take()
            .ok_or(ParentError::ChildAlreadyTransferred)?;
        Ok(Actions::create(Creations::one(child)))
    }
}

crate::topology! { worker_application {
    root: Parent { Worker(ParentChildrenWorker) => worker; }
    worker: StopOnShutdown<RefusedWorker> {}
} }

#[tokio::test(flavor = "current_thread")]
async fn refused_initialization_preserves_original_child_work_identity_and_provenance() {
    let payload: Box<[u8]> = Box::from([7, 13]);
    let allocation = payload.as_ptr();
    let mut sequence = CreationSequence::new();
    let previous = sequence
        .issue()
        .expect("prior incarnation correlation fits");
    let id = sequence
        .issue()
        .expect("one child fits the creator namespace");
    let work = Box::new(String::from("caller work survived"));
    let work_allocation = work.as_ptr();
    let root = Parent {
        child: Some(CreateChild::replacement(
            id,
            previous,
            RefusedWorker { payload }.stop_on_shutdown(),
        )),
    }
    .stop_on_shutdown();
    let ApplicationParts {
        disposition: outcome,
        root_report: _root_report,
        root: native,
        notifications,
        families: (),
    } = Application::with_topology(root, worker_application::Topology::new())
        .run_with(move |application| async move {
            application
                .lifecycle()
                .shutdown()
                .expect("shutdown admitted");
            work
        })
        .await
        .unwrap_or_else(|original| {
            drop(original);
            panic!("entered host");
        })
        .into_parts();
    let CompletedWork {
        output: work,
        cleanup,
    } = outcome.try_into_completed().unwrap_or_else(|original| {
        drop(original);
        panic!("work returned independently of cleanup");
    });
    assert_eq!(work.as_ptr(), work_allocation);
    assert_eq!(&*work, "caller work survived");
    cleanup.expect("parent cleanup completed");
    let RootRetirement { retirement, .. } = native.expect("parent retirement joined");
    let notifications = notifications.expect("parent original notifications transferred");
    assert!(notifications.termination.is_ok());
    assert!(notifications.retirement.is_ok());
    let ActorRetirement::Retained {
        custody:
            ActorCustody {
                descendants,
                child_failures: failures,
                ..
            },
        outcome: RetirementOutcome::Completed { settlements, .. },
    } = retirement
    else {
        panic!("parent completed");
    };
    assert!(descendants.is_empty());
    let mut returned = Vec::new();
    for action in settlements {
        let crate::behavior::CreationSettlement::Settled(creations) =
            action.creations.into_settlement()
        else {
            panic!("routed creation batch");
        };
        for creation in creations {
            let crate::behavior::SettledItem::Attempted(crate::behavior::ItemSettlement::Accepted(
                crate::behavior::ChildCreationOutcome::InitializationRejected { creation, error },
            )) = creation
            else {
                panic!("exact child initialization refusal");
            };
            assert_eq!(error, WorkerError::InitializationRefused);
            let (creation, route) = creation.into_parts();
            let (returned_id, child, kind) = creation.into_parts();
            assert_eq!(returned_id, id);
            assert_eq!(kind, CreationKind::Replacement { previous });
            assert_eq!(child.base().payload.as_ptr(), allocation);
            assert_eq!(&*child.base().payload, &[7, 13]);
            returned.push((returned_id, kind, route));
        }
    }
    assert_eq!(returned.len(), 1);
    assert!(
        failures.is_empty(),
        "no independent startup failure exists after the complete refusal returned"
    );
}

#[test]
fn blocking_runner_keeps_root_initialization_refusal() {
    let payload: Box<[u8]> = Box::from([11, 19]);
    let allocation = payload.as_ptr();
    let ApplicationParts {
        disposition: work,
        root: retirement,
        notifications,
        families: (),
        ..
    } = Application::new(RefusedWorker { payload })
        .run_blocking(Builder::new_current_thread())
        .unwrap_or_else(|_| panic!("the blocking runner owns its host"))
        .unwrap_or_else(|_| panic!("the owned host was entered"))
        .into_parts();

    let WorkOutcome::NotInvoked {
        work: None,
        startup_error: Some(_),
        cleanup: Ok(()),
    } = work
    else {
        panic!("root initialization refusal must withhold startup and join cleanup");
    };
    let RootRetirement { origin, retirement } = retirement.expect("the original root is joined");
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody,
        outcome:
            RetirementOutcome::InitializationRejected {
                error: WorkerError::InitializationRefused,
            },
    } = retirement
    else {
        panic!("the native root retains the initialization refusal");
    };
    assert_eq!(custody.behavior.payload.as_ptr(), allocation);
    assert_eq!(*custody.behavior.payload, [11, 19]);
    assert_joined_notifications(&notifications);
}

#[test]
fn blocking_runner_keeps_child_allocation_refusal() {
    let payload: Box<[u8]> = Box::from([23, 29]);
    let allocation = payload.as_ptr();
    let id = CreationSequence::new()
        .issue()
        .expect("one child correlation");
    let root = Parent {
        child: Some(CreateChild::birth(
            id,
            RefusedWorker { payload }.stop_on_shutdown(),
        )),
    };
    let scope = ApplicationScope {
        allocations: ApplicationAddresses::from_next(u64::MAX),
        ..ApplicationScope::new()
    };
    let ApplicationParts {
        disposition: work,
        root: retirement,
        notifications,
        families: (),
        ..
    } = scope
        .with_topology(root, worker_application::Topology::new())
        .run_blocking(Builder::new_current_thread())
        .unwrap_or_else(|_| panic!("the blocking runner owns its host"))
        .unwrap_or_else(|_| panic!("the owned host was entered"))
        .into_parts();

    let WorkOutcome::NotInvoked {
        work: None,
        startup_error: Some(_),
        cleanup: Ok(()),
    } = work
    else {
        panic!("child allocation exhaustion must withhold startup and join cleanup");
    };
    let RootRetirement { origin, retirement } = retirement.expect("the original root is joined");
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody,
        outcome:
            RetirementOutcome::EffectsFailed {
                error: SettlementFailure::Rejected,
                settlements,
                ..
            },
    } = retirement
    else {
        panic!("allocation refusal is a rejected native effect");
    };
    assert!(custody.descendants.is_empty());
    assert!(custody.child_failures.is_empty());
    let [row] = settlements
        .try_into()
        .unwrap_or_else(|_| panic!("the initialization row remains"));
    let CreationSettlement::Settled(creations) = row.creations.into_settlement() else {
        panic!("the initialization creation remains at its original position");
    };
    let mut creations = creations.into_iter();
    let Some(SettledItem::Attempted(ItemSettlement::Rejected {
        item,
        reason: CreationRejection::Allocation(AllocationRejection::Exhausted),
    })) = creations.next()
    else {
        panic!("the routed allocation rejection retains its original input");
    };
    let remaining_creation = creations.next();
    assert!(remaining_creation.is_none());
    let (creation, route) = item.into_parts();
    let (returned_id, child, kind) = creation.into_parts();
    assert_eq!(route, 0);
    assert_eq!(returned_id, id);
    assert_eq!(kind, CreationKind::Birth);
    assert_eq!(child.base().payload.as_ptr(), allocation);
    assert_eq!(*child.base().payload, [23, 29]);
    assert_joined_notifications(&notifications);
}

#[test]
fn blocking_runner_starts_after_accepted_child_initialization_refusal() {
    let payload: Box<[u8]> = Box::from([31, 37]);
    let allocation = payload.as_ptr();
    let id = CreationSequence::new()
        .issue()
        .expect("one child correlation");
    let root = Parent {
        child: Some(CreateChild::birth(
            id,
            RefusedWorker { payload }.stop_on_shutdown(),
        )),
    };
    // This timer supplies an active event even though run_blocking grants no caller work.
    let root = root.with_one_shot(Duration::ZERO, |_| Actions::stop());
    let mut builder = Builder::new_current_thread();
    builder.enable_time();
    let ApplicationParts {
        disposition: work,
        root: retirement,
        notifications,
        families: (),
        ..
    } = Application::with_topology(root, worker_application::Topology::new())
        .run_blocking(builder)
        .unwrap_or_else(|_| panic!("the blocking runner owns its host"))
        .unwrap_or_else(|_| panic!("the owned host was entered"))
        .into_parts();

    let WorkOutcome::Completed {
        output: None,
        cleanup: Ok(()),
    } = work
    else {
        panic!("the accepted child refusal must grant root startup");
    };
    let RootRetirement { origin, retirement } = retirement.expect("the original root is joined");
    assert_eq!(origin.address(), MailAddr::APPLICATION_ROOT);
    let ActorRetirement::Retained {
        custody,
        outcome:
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                settlements,
                ..
            },
    } = retirement
    else {
        panic!("the root processes the post-start timer and retires normally");
    };
    assert!(custody.descendants.is_empty());
    assert!(custody.child_failures.is_empty());
    let [stop, init] = settlements.try_into().unwrap_or_else(|_| {
        panic!("the timer stop and initialization rows remain in native custody");
    });
    assert_eq!(stop.become_, Step::Stop(Stopped));
    let CreationSettlement::Settled(stop_creations) = stop.creations.into_settlement() else {
        panic!("the timer stop retains its creation row");
    };
    assert!(
        stop_creations.is_empty(),
        "the timer stop must not own the startup receipt"
    );
    assert_eq!(init.become_, Step::Continue);
    let CreationSettlement::Settled(init_creations) = init.creations.into_settlement() else {
        panic!("initialization retains its creation row");
    };
    let mut refusals = init_creations.into_iter();
    let Some(SettledItem::Attempted(ItemSettlement::Accepted(
        ChildCreationOutcome::InitializationRejected { creation, error },
    ))) = refusals.next()
    else {
        panic!("the root retains the accepted child refusal");
    };
    let remaining_creation = refusals.next();
    assert!(remaining_creation.is_none());
    assert_eq!(error, WorkerError::InitializationRefused);
    let (creation, route) = creation.into_parts();
    let (returned_id, child, kind) = creation.into_parts();
    assert_eq!(route, 0);
    assert_eq!(returned_id, id);
    assert_eq!(kind, CreationKind::Birth);
    assert_eq!(child.base().payload.as_ptr(), allocation);
    assert_eq!(*child.base().payload, [31, 37]);
    assert_joined_notifications(&notifications);
}

fn assert_joined_notifications(notifications: &Result<ActorNotificationReceipts, RecvError>) {
    assert!(matches!(
        notifications,
        Ok(ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        })
    ));
}
