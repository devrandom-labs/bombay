use behavior_actors::TimerGeneration;
use bombay::behavior::{Actions, BehaviorActed, EstablishedDelivery, User};
use bombay::composition::StashRoute;
use bombay::prelude::{ActorExt as _, Application, MailAddr, TimerId};
use bombay::timing::{Lease, LeaseMessage, LeaseOutcome, LeaseRejection, LeaseRequest};
use bombay::workflow::{
    Workflow, WorkflowDefinition, WorkflowMessage, WorkflowOutcome, WorkflowRejection,
};
use bombay::{ApplicationScope, MailboxCapacity};
use core::time::Duration;

mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::assert_completed;
use templates::{Inbox, Route, admit, assert_drained, assert_pending, exchange, joined, reply};

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::too_many_lines,
    reason = "the entire ownership handoff must use the same live lease and both clients"
)]
async fn renewed_lease_expires_at_the_new_generation_and_fences_the_old_holder() {
    type Outcome = LeaseOutcome<&'static str>;
    let root = Lease::<MailAddr, _, Route<Outcome>>::new(TimerId(9)).stop_on_shutdown();
    let run = Application::new(root).run_with(|application| async move {
        let target = application.root().established_recipient();
        let mut first = application
            .external::<Inbox<Outcome>>()
            .expect("original lease customer");
        let mut second = application
            .external::<Inbox<Outcome>>()
            .expect("next lease customer");
        let long = Duration::from_secs(60);
        let short = Duration::from_millis(1);

        let first_route = first.recipient();
        let acquired = exchange(
            &mut first,
            &target,
            LeaseMessage::Acquire {
                holder: "original",
                duration: long,
                reply_to: first_route.clone(),
            },
        )
        .await;
        assert_eq!(
            acquired,
            LeaseOutcome::Acquired {
                holder: "original",
                generation: TimerGeneration(0),
            }
        );
        let renewed = exchange(
            &mut first,
            &target,
            LeaseMessage::Renew {
                holder: "original",
                generation: TimerGeneration(0),
                duration: short,
                reply_to: first_route.clone(),
            },
        )
        .await;
        assert_eq!(
            renewed,
            LeaseOutcome::Renewed {
                holder: "original",
                generation: TimerGeneration(1),
            }
        );
        let expired = reply(&mut first).await;
        assert_eq!(
            expired,
            LeaseOutcome::Expired {
                holder: "original",
                generation: TimerGeneration(1),
            }
        );

        let second_route = second.recipient();
        let successor = exchange(
            &mut second,
            &target,
            LeaseMessage::Acquire {
                holder: "successor",
                duration: long,
                reply_to: second_route.clone(),
            },
        )
        .await;
        assert_eq!(
            successor,
            LeaseOutcome::Acquired {
                holder: "successor",
                generation: TimerGeneration(2),
            }
        );

        let old_holder = exchange(
            &mut first,
            &target,
            LeaseMessage::Renew {
                holder: "original",
                generation: TimerGeneration(1),
                duration: long,
                reply_to: first_route,
            },
        )
        .await;
        assert_eq!(
            old_holder,
            LeaseOutcome::Rejected {
                request: LeaseRequest::Renew {
                    holder: "original",
                    generation: TimerGeneration(1),
                    duration: long,
                },
                reason: LeaseRejection::WrongHolder {
                    current: "successor"
                },
            }
        );
        let stale_generation = exchange(
            &mut second,
            &target,
            LeaseMessage::Release {
                holder: "successor",
                generation: TimerGeneration(1),
                reply_to: second_route.clone(),
            },
        )
        .await;
        assert_eq!(
            stale_generation,
            LeaseOutcome::Rejected {
                request: LeaseRequest::Release {
                    holder: "successor",
                    generation: TimerGeneration(1)
                },
                reason: LeaseRejection::StaleGeneration {
                    observed: TimerGeneration(1),
                    current: TimerGeneration(2)
                },
            }
        );
        let released = exchange(
            &mut second,
            &target,
            LeaseMessage::Release {
                holder: "successor",
                generation: TimerGeneration(2),
                reply_to: second_route,
            },
        )
        .await;
        assert_eq!(
            released,
            LeaseOutcome::Released {
                holder: "successor",
                generation: TimerGeneration(2),
            }
        );

        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        (first, second)
    });
    let ((mut first, mut second), terminal) = joined(run).await;
    assert_completed(terminal, None);
    assert_drained(&mut first).await;
    assert_drained(&mut second).await;
}

#[tokio::test(flavor = "current_thread")]
async fn workflow_cancellation_rejects_late_completion_and_leaves_dependents_blocked() {
    type Outcome = WorkflowOutcome<&'static str>;
    let root = Workflow::<MailAddr, _, Route<Outcome>>::new(WorkflowDefinition {
        steps: vec!["reserve", "ship", "notify"],
        dependencies: vec![("reserve", "ship"), ("ship", "notify")],
    })
    .expect("acyclic workflow")
    .stop_on_shutdown();
    let run = Application::new(root).run_with(|application| async move {
        let target = application.root().established_recipient();
        let mut caller = application
            .external::<Inbox<Outcome>>()
            .expect("workflow client");
        let route = caller.recipient();
        let started = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Start {
                reply_to: route.clone(),
            },
        )
        .await;
        assert_eq!(
            started,
            WorkflowOutcome::Started {
                activated: vec!["reserve"]
            }
        );
        let blocked = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Complete { step: "ship" },
        )
        .await;
        assert_eq!(
            blocked,
            WorkflowOutcome::Rejected(WorkflowRejection::Blocked { step: "ship" })
        );
        let advanced = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Complete { step: "reserve" },
        )
        .await;
        assert_eq!(
            advanced,
            WorkflowOutcome::Advanced {
                completed: "reserve",
                activated: vec!["ship"]
            }
        );

        let cancelled = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Cancel {
                reply_to: route.clone(),
            },
        )
        .await;
        assert_eq!(cancelled, WorkflowOutcome::Cancelled);
        let late = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Complete { step: "ship" },
        )
        .await;
        assert_eq!(
            late,
            WorkflowOutcome::Rejected(WorkflowRejection::Terminal { step: Some("ship") })
        );
        let restart = exchange(
            &mut caller,
            &target,
            WorkflowMessage::Start { reply_to: route },
        )
        .await;
        assert_eq!(
            restart,
            WorkflowOutcome::Rejected(WorkflowRejection::AlreadyStarted)
        );
        let shutdown = application.shutdown();
        assert_eq!(shutdown, Ok(()));
        caller
    });
    let (mut caller, terminal) = joined(run).await;
    assert_completed(terminal, None);
    assert_drained(&mut caller).await;
}

#[derive(Debug, PartialEq, Eq)]
enum LedgerNotice {
    Checkpoint,
    Booked(User<MailAddr, u8>),
}

enum LedgerCommand {
    Invoice(u8),
    Checkpoint,
    Open,
}

enum LedgerPhase {
    Waiting,
    Open,
}

struct Ledger {
    phase: LedgerPhase,
    notices: Route<LedgerNotice>,
}

#[bombay::actor(sends = { notices: Vec<EstablishedDelivery<Inbox<LedgerNotice>>> })]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor contract returns a typed success"
)]
impl Ledger {
    fn receive(&mut self, from: MailAddr, command: LedgerCommand) -> BehaviorActed<Self> {
        let notice = match command {
            LedgerCommand::Open => {
                self.phase = LedgerPhase::Open;
                return Ok(Actions::cont());
            }
            LedgerCommand::Checkpoint => LedgerNotice::Checkpoint,
            LedgerCommand::Invoice(message) => LedgerNotice::Booked(User { from, message }),
        };
        Ok(Actions::cont().send_notices(EstablishedDelivery::new(self.notices.clone(), notice)))
    }
}

#[tokio::test(flavor = "current_thread")]
async fn bounded_stash_replays_the_held_fifo_prefix_before_already_queued_new_work() {
    let scope = ApplicationScope::new()
        .mailbox_capacity(MailboxCapacity::new(4).expect("room for the release and queued suffix"));
    let mut notices = scope
        .external::<Inbox<LedgerNotice>>()
        .expect("ledger notices");
    let mut overflow = scope
        .external::<Inbox<User<MailAddr, LedgerCommand>>>()
        .expect("overflow inbox");
    let root = Ledger {
        phase: LedgerPhase::Waiting,
        notices: notices.recipient(),
    }
    .with_stash(2, overflow.recipient(), |ledger, command| match command {
        LedgerCommand::Open => StashRoute::Release,
        LedgerCommand::Checkpoint => StashRoute::Deliver,
        LedgerCommand::Invoice(_) => match ledger.phase {
            LedgerPhase::Waiting => StashRoute::Stash,
            LedgerPhase::Open => StashRoute::Deliver,
        },
    })
    .stop_on_shutdown();

    let run = scope
        .with_root(root)
        .run_with(move |application| async move {
            let target = application.root().established_recipient();
            let first = application
                .external::<Inbox<()>>()
                .expect("first invoice sender");
            let second = application
                .external::<Inbox<()>>()
                .expect("second invoice sender");

            admit(&first, &target, LedgerCommand::Invoice(10)).await;
            admit(&second, &target, LedgerCommand::Invoice(20)).await;
            admit(&first, &target, LedgerCommand::Checkpoint).await;
            let checkpoint = reply(&mut notices).await;
            assert_eq!(checkpoint, LedgerNotice::Checkpoint);
            assert_pending(&mut notices).await;
            assert_pending(&mut overflow).await;

            // On this current-thread host, the actor cannot take Open until all
            // three nonblocking admissions have queued the release and suffix.
            for (sender, command) in [
                (&first, LedgerCommand::Open),
                (&second, LedgerCommand::Invoice(30)),
                (&first, LedgerCommand::Invoice(40)),
            ] {
                let admitted = sender.try_send(&target, command);
                assert!(admitted.is_ok());
            }
            for (from, message) in [
                (first.address(), 10),
                (second.address(), 20),
                (second.address(), 30),
                (first.address(), 40),
            ] {
                let booked = reply(&mut notices).await;
                assert_eq!(booked, LedgerNotice::Booked(User { from, message }));
            }
            let shutdown = application.shutdown();
            assert_eq!(shutdown, Ok(()));
            (notices, overflow)
        });
    let ((mut notices, mut overflow), terminal) = joined(run).await;
    assert_completed(terminal, None);
    assert_drained(&mut notices).await;
    assert_drained(&mut overflow).await;
}
