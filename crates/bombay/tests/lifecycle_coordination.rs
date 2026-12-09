//! Live `Application` witnesses for the phased shutdown coordinators and terminal
//! propagation (CAT-01).

mod application_support;

use bombay::RetirementOutcome;
use bombay::behavior::{BehaviorSettlements, Never, Protocol};
use bombay::prelude::{ActorRetirement, Completion, MailAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BOUND: Duration = Duration::from_secs(5);

type Log = Arc<Mutex<Vec<&'static str>>>;

#[derive(Clone, Copy)]
enum Finalization {
    Completes,
    Panics,
}

#[derive(Debug, PartialEq, Eq)]
enum Descendant {
    Completed,
    Panicked(u64),
}

fn descendant<R, Root, Failures>(retirement: ActorRetirement<R, Root, Failures>) -> Descendant
where
    R: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
{
    match retirement {
        ActorRetirement::Retained {
            outcome:
                RetirementOutcome::Completed {
                    completion: Completion::Stopped,
                    ..
                },
            ..
        } => Descendant::Completed,
        ActorRetirement::Retained {
            outcome: RetirementOutcome::TransitionPanicked { payload, .. },
            ..
        } => Descendant::Panicked(
            *payload
                .downcast::<u64>()
                .unwrap_or_else(|_| panic!("the panic payload is the scripted code")),
        ),
        _ => panic!("a phase child either stops or panics inside its phase"),
    }
}

mod heterogeneous {
    //! `HeterogeneousShutdownCoordinator` through `shutdown_after_children`:
    //! children of two different types stop in the declared phase order, which
    //! is the reverse of their creation order.

    use super::{BOUND, Descendant, Finalization, Log, descendant};
    use crate::application_support::current_thread_host;
    use behavior_actors::{FinalizeOnShutdown, ShutdownRequested};
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{Children, CreationSequence, Never, NoBirths, NoSends};
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{
        ActorNotificationReceipts, ActorRetirement, ApplicationParts, RetirementOutcome,
        RootRetirement,
    };
    use std::panic::panic_any;
    use std::sync::Arc;
    use tokio::time::timeout;

    const LEAF_PANIC: u64 = 313;

    struct Base {
        log: Log,
    }
    struct Leaf {
        log: Log,
        finalization: Finalization,
    }

    #[bombay::actor]
    impl Base {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    #[bombay::actor]
    impl Leaf {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn base_stops(
        child: &mut Base,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("base");
        Actions::cont()
    }

    fn leaf_stops(
        child: &mut Leaf,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push("leaf");
        if matches!(child.finalization, Finalization::Panics) {
            panic_any(LEAF_PANIC);
        }
        Actions::cont()
    }

    struct Parent {
        log: Log,
        finalization: Finalization,
    }

    #[bombay::actor(
        message = Never,
        births = {
            base: FinalizeOnShutdown<Base>,
            leaf: FinalizeOnShutdown<Leaf>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let base = creations.issue().expect("the base creation ID exists");
            let leaf = creations.issue().expect("the leaf creation ID exists");
            let children = Children::<MailAddr>::new()
                .child(
                    base,
                    Base {
                        log: Arc::clone(&self.log),
                    }
                    .finalize_on_shutdown(base_stops),
                )
                .child(
                    leaf,
                    Leaf {
                        log: Arc::clone(&self.log),
                        finalization: self.finalization,
                    }
                    .finalize_on_shutdown(leaf_stops),
                )
                .into_creates();
            Ok(Actions::create(children))
        }
    }

    bombay::topology! {
        layered {
            root: Parent {
                Base(ParentChildrenBase) => base;
                Leaf(ParentChildrenLeaf) => leaf;
            }
            base {}
            leaf {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct PhaseReport {
        log: Vec<&'static str>,
        base: Descendant,
        leaf: Descendant,
    }

    fn run_in_phase_order(finalization: Finalization) -> PhaseReport {
        let log = Log::default();
        let application = shutdown_after_children(Parent {
            log: Arc::clone(&log),
            finalization,
        })
        .shutdown_phase(ParentChild::Leaf)
        .shutdown_phase(ParentChild::Base)
        .finish();
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, layered::Topology::new()).run_with(
                    |application| async move {
                        let shutdown = application.shutdown();
                        assert_eq!(shutdown, Ok(()));
                        timeout(BOUND, application.termination()).await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the two-phase topology activates and shuts down");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: Ok(termination),
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { retirement, .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work completes within its bound and the joined root is notified");
        };
        assert_eq!(termination, Ok(Exit::Normal));
        let ActorRetirement::Retained { custody, outcome } = retirement else {
            panic!("the joined root keeps its custody");
        };
        assert!(matches!(
            outcome,
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            }
        ));
        let mut base = None;
        let mut leaf = None;
        for member in custody.descendants {
            match member {
                layered::RootRetirements::Base { retirement, .. } => {
                    base = Some(descendant(*retirement));
                }
                layered::RootRetirements::Leaf { retirement, .. } => {
                    leaf = Some(descendant(*retirement));
                }
            }
        }
        PhaseReport {
            log: log.lock().expect("the log is not poisoned").clone(),
            base: base.expect("the base child retires inside the root"),
            leaf: leaf.expect("the leaf child retires inside the root"),
        }
    }

    #[test]
    fn phases_run_in_declared_order_not_creation_order() {
        assert_eq!(
            run_in_phase_order(Finalization::Completes),
            PhaseReport {
                log: vec!["leaf", "base"],
                base: Descendant::Completed,
                leaf: Descendant::Completed,
            }
        );
    }

    #[test]
    fn panicking_phase_keeps_its_outcome_and_lets_the_later_phase_run() {
        assert_eq!(
            run_in_phase_order(Finalization::Panics),
            PhaseReport {
                log: vec!["leaf", "base"],
                base: Descendant::Completed,
                leaf: Descendant::Panicked(LEAF_PANIC),
            }
        );
    }
}

mod homogeneous {
    //! `ShutdownCoordinator` through `Application`: both children are the one
    //! concrete child protocol, and the explicit plan names them by creation ID.

    use super::{BOUND, Descendant, Log, descendant};
    use crate::application_support::current_thread_host;
    use behavior_actors::{
        FinalizeOnShutdown, ShutdownCoordinator, ShutdownPlan, ShutdownRequested,
    };
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        ChildHead, CreateChild, CreationSequence, Creations, Never, NoBirths, NoSends,
    };
    use bombay::prelude::*;
    use bombay::{
        ActorNotificationReceipts, ActorRetirement, ApplicationParts, RetirementOutcome,
        RootRetirement,
    };
    use std::sync::Arc;
    use tokio::time::timeout;

    struct Worker {
        name: &'static str,
        log: Log,
    }

    #[bombay::actor]
    impl Worker {
        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn worker_stops(
        child: &mut Worker,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        child
            .log
            .lock()
            .expect("the log is not poisoned")
            .push(child.name);
        Actions::cont()
    }

    struct Parent {
        log: Log,
    }

    #[bombay::actor(
        message = Never,
        births = { worker: FinalizeOnShutdown<Worker> },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let mut creations = CreationSequence::new();
            let first = creations.issue().expect("the first creation ID exists");
            let second = creations.issue().expect("the second creation ID exists");
            let worker = |name| Worker {
                name,
                log: Arc::clone(&self.log),
            };
            let children = Creations::one(CreateChild::birth(
                first,
                worker("first").finalize_on_shutdown(worker_stops),
            ))
            .and(CreateChild::birth(
                second,
                worker("second").finalize_on_shutdown(worker_stops),
            ));
            Ok(Actions::create(children))
        }
    }

    bombay::topology! {
        pair {
            root: Parent {
                Worker(ParentChildrenWorker) => worker;
            }
            worker {}
        }
    }

    #[test]
    fn explicit_plan_stops_children_in_phase_order() {
        let mut creations = CreationSequence::new();
        let first = creations.issue().expect("the first creation ID exists");
        let second = creations.issue().expect("the second creation ID exists");
        let plan = ShutdownPlan::new([vec![second], vec![first]])
            .expect("two distinct children form two phases");
        let log = Log::default();
        let application = ShutdownCoordinator::<Parent, FinalizeOnShutdown<Worker>, ChildHead>::new(
            Parent {
                log: Arc::clone(&log),
            },
            plan,
        );
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, pair::Topology::new()).run_with(
                    |application| async move {
                        let shutdown = application.shutdown();
                        assert_eq!(shutdown, Ok(()));
                        timeout(BOUND, application.termination()).await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the coordinated topology activates and shuts down");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: Ok(termination),
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { retirement, .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work completes within its bound and the joined root is notified");
        };
        assert_eq!(termination, Ok(Exit::Normal));
        let ActorRetirement::Retained { custody, outcome } = retirement else {
            panic!("the joined root keeps its custody");
        };
        assert!(matches!(
            outcome,
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            }
        ));
        let workers: Vec<Descendant> = custody
            .descendants
            .into_iter()
            .map(|pair::RootRetirements { retirement, .. }| descendant(*retirement))
            .collect();
        assert_eq!(workers, [Descendant::Completed, Descendant::Completed]);
        assert_eq!(
            *log.lock().expect("the log is not poisoned"),
            vec!["second", "first"]
        );
    }
}

mod propagation {
    //! `PropagateTermination` through `Application`: the observed child's exact
    //! terminal outcome becomes the root's own when the policy says so, and is
    //! consumed locally otherwise. A child that stops at startup is observed by a
    //! plain root that only propagation or a command can stop; a child that panics
    //! inside its shutdown reaction is observed by a root with a shutdown lane.

    use super::{BOUND, Descendant, descendant};
    use crate::application_support::current_thread_host;
    use behavior_actors::{
        ChildTermination, FinalizeOnShutdown, PropagateTermination, ShutdownRequested,
        TerminalDisposition, TerminalOutcome, TerminalPropagationPolicy, TerminalPropagationState,
        propagate_abnormal, propagate_all,
    };
    use bombay::WorkOutcome;
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Behavior, ChildHead, CreateChild, CreationSequence, Creations, Never, NoBirths, NoSends,
    };
    use bombay::lifecycle::shutdown_after_children;
    use bombay::prelude::*;
    use bombay::{
        ActorCustody, ActorNotificationReceipts, ActorRetirement, ApplicationParts,
        RetirementOutcome, RootRetirement,
    };
    use std::fmt::Debug;
    use std::panic::panic_any;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    const WORKER_PANIC: u64 = 7;

    /// Notified by the discharging policy at the moment the root decides, which
    /// precedes the state change and every later command.
    static POLICY_DECIDED: Notify = Notify::const_new();

    fn propagate_abnormal_and_announce(outcome: &TerminalOutcome<MailAddr>) -> TerminalDisposition {
        let disposition = propagate_abnormal(outcome);
        POLICY_DECIDED.notify_one();
        disposition
    }

    #[derive(Clone, Copy)]
    enum Ending {
        StopsAtStart,
        PanicsWhenFinalized,
    }

    #[derive(Clone, Copy)]
    enum Wait {
        ForRootToTerminate,
        ForPolicyThenStopRoot,
    }

    struct Worker {
        ending: Ending,
    }

    #[bombay::actor]
    impl Worker {
        fn init(&mut self) -> BehaviorActed<Self> {
            match self.ending {
                Ending::StopsAtStart => Ok(Actions::stop()),
                Ending::PanicsWhenFinalized => Ok(Actions::cont()),
            }
        }

        fn receive(&mut self, message: Never) -> BehaviorActed<Self> {
            match message {}
        }
    }

    fn worker_finalizes(
        worker: &mut Worker,
        _: ShutdownRequested,
    ) -> Actions<MailAddr, Never, NoSends, NoBirths> {
        if matches!(worker.ending, Ending::PanicsWhenFinalized) {
            panic_any(WORKER_PANIC);
        }
        Actions::cont()
    }

    enum Command {
        Stop,
    }

    struct Parent {
        ending: Ending,
    }

    #[bombay::actor(
        births = { worker: FinalizeOnShutdown<Worker> },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let worker = CreationSequence::new()
                .issue()
                .expect("the worker creation ID exists");
            Ok(Actions::create(Creations::one(CreateChild::birth(
                worker,
                Worker {
                    ending: self.ending,
                }
                .finalize_on_shutdown(worker_finalizes),
            ))))
        }

        fn receive(&mut self, message: Command) -> BehaviorActed<Self> {
            match message {
                Command::Stop => Ok(Actions::stop()),
            }
        }
    }

    bombay::topology! {
        observed {
            root: Parent {
                Worker(ParentChildrenWorker) => worker;
            }
            worker {}
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum RootEnd {
        Terminated(TerminalOutcome<MailAddr>),
        StoppedByCommand(TerminalOutcome<MailAddr>),
    }

    #[derive(Debug, PartialEq, Eq)]
    enum ReportPublication {
        Published,
        Absent,
    }

    #[derive(Debug, PartialEq, Eq)]
    struct Propagation {
        end: RootEnd,
        state: TerminalPropagationState,
        report: ReportPublication,
        worker: Descendant,
    }

    type Observation =
        ChildTermination<<FinalizeOnShutdown<Worker> as Behavior>::Protocol, ChildHead>;

    fn observation() -> Observation {
        ChildTermination::new(
            CreationSequence::new()
                .issue()
                .expect("the worker creation ID exists"),
        )
    }

    fn publication<Refusal: Debug>(report: Option<Result<(), Refusal>>) -> ReportPublication {
        match report {
            Some(Ok(())) => ReportPublication::Published,
            None => ReportPublication::Absent,
            Some(Err(refused)) => {
                panic!("the terminal report publication was refused: {refused:?}")
            }
        }
    }

    fn observe_stopped_child(
        policy: TerminalPropagationPolicy<MailAddr>,
        wait: Wait,
    ) -> Propagation {
        let application = PropagateTermination::new(
            Parent {
                ending: Ending::StopsAtStart,
            },
            observation(),
            policy,
        );
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, observed::Topology::new()).run_with(
                    |application| async move {
                        match wait {
                            Wait::ForRootToTerminate => {
                                let termination =
                                    timeout(BOUND, application.termination()).await.expect(
                                        "the propagated outcome ends the root within its bound",
                                    );
                                RootEnd::Terminated(termination)
                            }
                            Wait::ForPolicyThenStopRoot => {
                                timeout(BOUND, POLICY_DECIDED.notified())
                                    .await
                                    .expect("the root decides within its bound");
                                let sender = application
                                    .sender()
                                    .expect("the application allocates an external sender");
                                let sent = sender.send(Command::Stop).await;
                                assert!(sent.is_ok(), "the discharging root admits its command");
                                let termination = timeout(BOUND, application.termination())
                                    .await
                                    .expect("the command ends the root within its bound");
                                RootEnd::StoppedByCommand(termination)
                            }
                        }
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the observing topology activates");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: end,
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { retirement, .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work completes and the joined root is notified");
        };
        let ActorRetirement::Retained { custody, outcome } = retirement else {
            panic!("the joined root keeps its custody");
        };
        assert!(matches!(
            outcome,
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            }
        ));
        let ActorCustody {
            behavior,
            terminal_report,
            descendants,
            ..
        } = custody;
        let Ok([observed::RootRetirements { retirement, .. }]) = <[_; 1]>::try_from(descendants)
        else {
            panic!("the root retains exactly its one worker");
        };
        Propagation {
            end,
            state: behavior.state(),
            report: publication(terminal_report),
            worker: descendant(*retirement),
        }
    }

    fn observe_panicking_child(policy: TerminalPropagationPolicy<MailAddr>) -> Propagation {
        let application = PropagateTermination::new(
            shutdown_after_children(Parent {
                ending: Ending::PanicsWhenFinalized,
            })
            .shutdown_phase(ParentChild::Worker)
            .finish(),
            observation(),
            policy,
        );
        let host = current_thread_host();
        let outcome = host
            .block_on(
                Application::with_topology(application, observed::Topology::new()).run_with(
                    |application| async move {
                        let shutdown = application.shutdown();
                        assert_eq!(shutdown, Ok(()));
                        timeout(BOUND, application.termination()).await
                    },
                ),
            )
            .unwrap_or_else(|failed| {
                drop(failed);
                panic!("the observing topology activates");
            })
            .into_parts();
        let ApplicationParts {
            disposition:
                WorkOutcome::Completed {
                    output: Ok(termination),
                    cleanup: Ok(()),
                },
            root: Ok(RootRetirement { retirement, .. }),
            notifications:
                Ok(ActorNotificationReceipts {
                    termination: Ok(()),
                    retirement: Ok(()),
                }),
            ..
        } = outcome
        else {
            panic!("the work completes within its bound and the joined root is notified");
        };
        let ActorRetirement::Retained { custody, outcome } = retirement else {
            panic!("the joined root keeps its custody");
        };
        assert!(matches!(
            outcome,
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            }
        ));
        let ActorCustody {
            behavior,
            terminal_report,
            descendants,
            ..
        } = custody;
        let Ok([observed::RootRetirements { retirement, .. }]) = <[_; 1]>::try_from(descendants)
        else {
            panic!("the root retains exactly its one worker");
        };
        Propagation {
            end: RootEnd::Terminated(termination),
            state: behavior.state(),
            report: publication(terminal_report),
            worker: descendant(*retirement),
        }
    }

    #[test]
    fn propagate_all_republishes_a_normal_child_exit() {
        assert_eq!(
            observe_stopped_child(propagate_all, Wait::ForRootToTerminate),
            Propagation {
                end: RootEnd::Terminated(Ok(Exit::Normal)),
                state: TerminalPropagationState::Propagated,
                report: ReportPublication::Published,
                worker: Descendant::Completed,
            }
        );
    }

    #[test]
    fn propagate_abnormal_discharges_a_normal_child_exit_and_keeps_the_root_alive() {
        assert_eq!(
            observe_stopped_child(propagate_abnormal_and_announce, Wait::ForPolicyThenStopRoot),
            Propagation {
                end: RootEnd::StoppedByCommand(Ok(Exit::Normal)),
                state: TerminalPropagationState::Discharged,
                report: ReportPublication::Absent,
                worker: Descendant::Completed,
            }
        );
    }

    #[test]
    fn propagate_abnormal_republishes_a_child_panic() {
        assert_eq!(
            observe_panicking_child(propagate_abnormal),
            Propagation {
                end: RootEnd::Terminated(Err(Crash::Panicked)),
                state: TerminalPropagationState::Propagated,
                report: ReportPublication::Published,
                worker: Descendant::Panicked(WORKER_PANIC),
            }
        );
    }
}
