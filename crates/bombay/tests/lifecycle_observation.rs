//! Live `Application` witnesses for `Task`, logical peer observation and
//! peer-target terminal propagation (CAT-01).

mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use std::time::Duration;

const BOUND: Duration = Duration::from_secs(5);

mod task {
    //! `Task` through `Application`: one command ends it with one typed fact.

    use crate::application_support::{assert_completed, current_thread_host};
    use crate::templates::{Inbox, Route, assert_drained, exchange, joined};
    use behavior_actors::TaskState;
    use bombay::ApplicationScope;
    use bombay::lifecycle::{Task, TaskMessage, TaskResult};
    use bombay::prelude::*;

    type Result = TaskResult<u8>;
    type Root = Task<MailAddr, u8, Route<Result>>;

    fn run_one(
        command: fn(Route<Result>) -> TaskMessage<u8, Route<Result>>,
    ) -> (Result, TaskState) {
        current_thread_host().block_on(async {
            let scope = ApplicationScope::new();
            let mut results = scope
                .external::<Inbox<Result>>()
                .expect("the result recipient starts");
            let (result, terminal) = joined(scope.with_root(Root::new()).run_with(
                |application| async move {
                    let reply_to = results.recipient();
                    let task = application.root().established_recipient();
                    let result = exchange(&mut results, &task, command(reply_to)).await;
                    let termination = application.termination().await;
                    assert_eq!(termination, Ok(Exit::Normal));
                    assert_drained(&mut results).await;
                    result
                },
            ))
            .await;
            let state = terminal
                .retirement
                .behavior()
                .expect("the task is retained")
                .state();
            assert_completed(terminal, None);
            (result, state)
        })
    }

    #[test]
    fn completion_reports_the_owned_result_and_stops() {
        let observed = run_one(|reply_to| TaskMessage::Complete {
            result: 42,
            reply_to,
        });
        assert_eq!(observed, (TaskResult::Completed(42), TaskState::Completed));
    }

    #[test]
    fn cancellation_reports_cancelled_and_stops() {
        let observed = run_one(|reply_to| TaskMessage::Cancel { reply_to });
        assert_eq!(observed, (TaskResult::Cancelled, TaskState::Cancelled));
    }
}

mod peers {
    //! `Watch`, `TerminationMonitor` and peer-target `PropagateTermination`.
    //! Every child is one `Peer` protocol, so each observer resolves its target
    //! in its own protocol space. The root creates the targets in `init` and each
    //! observer in a later transition, after the target announced its address.

    use super::BOUND;
    use crate::application_support::current_thread_host;
    use crate::templates::assert_drained;
    use behavior_actors::{
        PeerStopped, PeerTermination, PropagateTermination, TerminalPropagationPolicy,
        TerminalPropagationState, TerminationMonitor, TerminationObservation, Watch,
        propagate_abnormal, propagate_all,
    };
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Behavior, BehaviorSettlements, ChildChoice, CreateChild, CreationSequence, Creations,
        EstablishedDelivery, EstablishedRecipient, MessageProtocol, Never, NoBirths, Protocol,
    };
    use bombay::prelude::*;
    use bombay::{
        ActorCustody, ActorNotificationReceipts, ActorRetirement, ActorSpace, ApplicationHandle,
        ApplicationParts, ApplicationScope, CompletedApplicationWork, ExternalActor, Hosts,
        RetirementOutcome, RootRetirement,
    };
    use std::future::Future;
    use std::panic::panic_any;
    use tokio::time::timeout;

    const SCRIPTED_PANIC: u64 = 11;

    type Signals = MessageProtocol<MailAddr, Signal>;
    type Observed = (MailAddr, Result<Exit<MailAddr>, Crash>);

    #[derive(Debug)]
    enum Signal {
        Ready(Name),
        /// The answer to a probe, with every stop the peer's watch accepted.
        Alive(Vec<Observed>),
        Stopped(Observed),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Name {
        Watched,
        Bystander,
        Observer,
    }

    struct Peer {
        name: Name,
        signals: EstablishedRecipient<Signals>,
        seen: Vec<Observed>,
    }

    enum PeerCommand {
        Probe,
        Stop,
        Panic,
    }

    #[bombay::actor(sends = { signals: Vec<EstablishedDelivery<Signals>> })]
    impl Peer {
        fn init(&mut self) -> BehaviorActed<Self> {
            Ok(self.signal(Signal::Ready(self.name)))
        }

        fn receive(&mut self, command: PeerCommand) -> BehaviorActed<Self> {
            match command {
                PeerCommand::Probe => Ok(self.signal(Signal::Alive(self.seen.clone()))),
                PeerCommand::Stop => Ok(Actions::stop()),
                PeerCommand::Panic => panic_any(SCRIPTED_PANIC),
            }
        }
    }

    impl Peer {
        fn signal(&self, signal: Signal) -> Actions<MailAddr, Never, PeerSends, NoBirths> {
            Actions::cont().send_signals(EstablishedDelivery::new(self.signals.clone(), signal))
        }
    }

    fn record(
        peer: &mut Peer,
        stopped: MailAddr,
        outcome: &std::result::Result<Exit<MailAddr>, Crash>,
    ) -> bombay::behavior::Become {
        peer.seen.push((stopped, *outcome));
        bombay::behavior::Step::Continue
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "the monitor reaction type transfers the complete terminal report"
    )]
    fn report(
        peer: &mut Peer,
        stopped: PeerStopped<MailAddr>,
    ) -> Actions<MailAddr, Never, PeerSends, NoBirths> {
        peer.signal(Signal::Stopped((stopped.peer, stopped.outcome)))
    }

    enum Observe {
        Watch(MailAddr),
        Monitor(MailAddr),
        Propagate(MailAddr, TerminalPropagationPolicy<MailAddr>),
    }

    struct Parent {
        signals: EstablishedRecipient<Signals>,
        creations: CreationSequence,
    }

    impl Parent {
        fn peer(&self, name: Name) -> Peer {
            Peer {
                name,
                signals: self.signals.clone(),
                seen: Vec::new(),
            }
        }
    }

    #[bombay::actor(
        births = {
            target: Peer,
            watcher: Watch<Peer>,
            monitor: TerminationMonitor<Peer>,
            propagator: PropagateTermination<Peer, PeerTermination<MailAddr>>,
        },
        creation_settlements = retain_for_retirement,
    )]
    impl Parent {
        fn init(&mut self) -> BehaviorActed<Self> {
            let watched = self.creations.issue().expect("the watched ID exists");
            let bystander = self.creations.issue().expect("the bystander ID exists");
            let target = |name| {
                ChildChoice::Tail(ChildChoice::Tail(ChildChoice::Tail(ChildChoice::Head(
                    self.peer(name),
                ))))
            };
            Ok(Actions::create(
                Creations::one(CreateChild::birth(watched, target(Name::Watched)))
                    .and(CreateChild::birth(bystander, target(Name::Bystander))),
            ))
        }

        fn receive(&mut self, command: Observe) -> BehaviorActed<Self> {
            let id = self.creations.issue().expect("the observer ID exists");
            let observer = self.peer(Name::Observer);
            // The sum lists the `births` declaration from its last entry.
            let child =
                match command {
                    Observe::Propagate(target, policy) => ChildChoice::Head(
                        PropagateTermination::new(observer, PeerTermination::new(target), policy),
                    ),
                    Observe::Monitor(target) => ChildChoice::Tail(ChildChoice::Head(
                        TerminationMonitor::new(observer, target, report),
                    )),
                    Observe::Watch(target) => ChildChoice::Tail(ChildChoice::Tail(
                        ChildChoice::Head(Watch::new(observer, target, record)),
                    )),
                };
            Ok(Actions::create(Creations::one(CreateChild::birth(
                id, child,
            ))))
        }
    }

    bombay::topology! {
        observation {
            root: Parent {
                Target(ParentChildrenTarget) => target;
                Watcher(ParentChildrenWatcher) => watcher;
                Monitor(ParentChildrenMonitor) => monitor;
                Propagator(ParentChildrenPropagator) => propagator;
            }
            target in peers {}
            watcher in peers {}
            monitor in peers {}
            propagator in peers {}
            hosts { peers: Peer; }
        }
    }

    type Root = StopOnShutdown<Parent>;
    type Handle = ApplicationHandle<Parent, <Root as Behavior>::Event>;
    type Peers = ActorSpace<Peer>;

    /// Everything a scenario needs to talk to the running tree.
    struct Link {
        application: Handle,
        peers: Peers,
        inbox: ExternalActor<Signals>,
    }

    impl Link {
        async fn signal(&mut self) -> (MailAddr, Signal) {
            let user = timeout(BOUND, self.inbox.receive())
                .await
                .expect("a signal arrives within its bound")
                .expect("the signal inbox stays open");
            (user.from, user.message)
        }

        /// A peer announces from `init`, before it is published. Publication
        /// follows the whole initialization, so waiting for it proves both that
        /// the peer resolves and that its observation is installed.
        async fn published(&self, peer: MailAddr) {
            timeout(BOUND, async {
                while self.peers.resolve(&peer).is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the announced peer is published within its bound");
        }

        async fn ready(&mut self, expected: Name) -> MailAddr {
            let (from, signal) = self.signal().await;
            assert!(
                matches!(signal, Signal::Ready(name) if name == expected),
                "expected {expected:?} to announce itself, got {signal:?}"
            );
            self.published(from).await;
            from
        }

        /// The two targets announce themselves in no particular order.
        async fn targets(&mut self) -> (MailAddr, MailAddr) {
            let first = self.signal().await;
            let second = self.signal().await;
            let (watched, bystander) = match (first, second) {
                (
                    (watched, Signal::Ready(Name::Watched)),
                    (other, Signal::Ready(Name::Bystander)),
                )
                | (
                    (other, Signal::Ready(Name::Bystander)),
                    (watched, Signal::Ready(Name::Watched)),
                ) => (watched, other),
                unexpected => panic!("both targets announce themselves once: {unexpected:?}"),
            };
            self.published(watched).await;
            self.published(bystander).await;
            (watched, bystander)
        }

        async fn send(&self, to: MailAddr, command: PeerCommand) {
            let recipient = self
                .peers
                .resolve(&to)
                .expect("the live peer is registered")
                .established_recipient();
            let sender = self
                .application
                .sender_to(recipient)
                .expect("the exact peer accepts an external sender");
            let sent = sender.send(command).await;
            assert!(sent.is_ok(), "the live peer admits its command");
        }

        /// Send the command that ends a peer and wait until it has terminated.
        async fn end(&self, peer: MailAddr, command: PeerCommand) {
            let termination = self
                .peers
                .resolve(&peer)
                .expect("the live peer is registered")
                .termination();
            self.send(peer, command).await;
            let ended = timeout(BOUND, termination).await;
            assert!(ended.is_ok(), "the peer terminates within its bound");
        }

        async fn probe(&mut self, to: MailAddr) -> Vec<Observed> {
            self.send(to, PeerCommand::Probe).await;
            let (from, signal) = self.signal().await;
            assert_eq!(from, to);
            let Signal::Alive(seen) = signal else {
                panic!("expected the probe answer, got {signal:?}");
            };
            seen
        }

        /// A local environment rotates between its mailbox and its observations,
        /// so of two probes in a row the second is answered only after a report
        /// that was already waiting has been handled.
        async fn probe_past_reports(&mut self, to: MailAddr) -> Vec<Observed> {
            self.probe(to).await;
            self.probe(to).await
        }

        async fn observe(&mut self, observe: Observe) -> MailAddr {
            let sender = self
                .application
                .sender()
                .expect("the application allocates an external sender");
            let sent = sender.send(observe).await;
            assert!(sent.is_ok(), "the root admits the observation command");
            self.ready(Name::Observer).await
        }

        async fn stopped(&mut self) -> (MailAddr, Observed) {
            match self.signal().await {
                (from, Signal::Stopped(observed)) => (from, observed),
                (_, signal) => panic!("expected a stop report, got {signal:?}"),
            }
        }

        async fn finish(mut self) {
            let shutdown = self.application.shutdown();
            assert_eq!(shutdown, Ok(()));
            let termination = timeout(BOUND, self.application.termination())
                .await
                .expect("the root stops within its bound");
            assert_eq!(termination, Ok(Exit::Normal));
            assert_drained(&mut self.inbox).await;
        }
    }

    /// How one child ended.
    #[derive(Debug, PartialEq, Eq)]
    enum End {
        Stopped,
        Panicked(u64),
        CancelledByRoot,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Publication {
        Published,
        Absent,
    }

    /// Every child the root retains, with how it ended and what it kept.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Tree {
        watched: Option<End>,
        bystander: Option<End>,
        watcher: Option<End>,
        monitor: Option<(End, TerminationObservation)>,
        propagator: Option<(End, TerminalPropagationState, Publication)>,
    }

    fn end<Behaviour, Root, Failures>(
        retirement: ActorRetirement<Behaviour, Root, Failures>,
    ) -> (End, ActorCustody<Behaviour, Root, Failures>)
    where
        Behaviour: BehaviorSettlements<Protocol: Protocol<Addr = MailAddr>, Ph = Never>,
    {
        let ActorRetirement::Retained { custody, outcome } = retirement else {
            panic!("a joined child keeps its custody");
        };
        let end = match outcome {
            RetirementOutcome::Completed {
                completion: Completion::Stopped,
                ..
            } => End::Stopped,
            RetirementOutcome::TransitionPanicked { payload, .. } => End::Panicked(
                *payload
                    .downcast::<u64>()
                    .unwrap_or_else(|_| panic!("the panic payload is the scripted code")),
            ),
            RetirementOutcome::OwnerCancelled { .. } => End::CancelledByRoot,
            _ => panic!("a child stops, panics as scripted or is cancelled by the root"),
        };
        assert!(custody.capability_failures.is_empty());
        assert!(custody.additional_failures.is_empty());
        assert!(custody.retirement_failures.is_empty());
        (end, custody)
    }

    fn tree(descendants: Vec<observation::RootRetirements>) -> Tree {
        let mut tree = Tree::default();
        for member in descendants {
            let replaced = match member {
                observation::RootRetirements::Target { retirement, .. } => {
                    let (end, custody) = end(*retirement);
                    match custody.behavior.name {
                        Name::Watched => tree.watched.replace(end).is_some(),
                        Name::Bystander => tree.bystander.replace(end).is_some(),
                        Name::Observer => panic!("a target is not an observer"),
                    }
                }
                observation::RootRetirements::Watcher { retirement, .. } => {
                    tree.watcher.replace(end(*retirement).0).is_some()
                }
                observation::RootRetirements::Monitor { retirement, .. } => {
                    let (end, custody) = end(*retirement);
                    let observation = custody.behavior.observation();
                    tree.monitor.replace((end, observation)).is_some()
                }
                observation::RootRetirements::Propagator { retirement, .. } => {
                    let (end, custody) = end(*retirement);
                    let publication = match custody.terminal_report {
                        Some(Ok(())) => Publication::Published,
                        None => Publication::Absent,
                        Some(Err(_)) => panic!("the terminal report publication was refused"),
                    };
                    let state = custody.behavior.state();
                    tree.propagator.replace((end, state, publication)).is_some()
                }
            };
            assert!(!replaced, "each child is retained exactly once");
        }
        tree
    }

    /// Run one scenario and return the children the stopped root retains.
    fn run<Scenario, Running>(scenario: Scenario) -> Tree
    where
        Scenario: FnOnce(Link) -> Running,
        Running: Future<Output = ()>,
    {
        current_thread_host().block_on(async {
            let scope = ApplicationScope::new();
            let inbox = scope
                .external::<Signals>()
                .expect("the signal inbox starts");
            let parent = Parent {
                signals: inbox.recipient(),
                creations: CreationSequence::new(),
            };
            let topology = observation::Topology::new();
            let peers = Hosts::<Peer>::space(&topology).clone();
            let outcome = scope
                .with_topology(parent.stop_on_shutdown(), topology)
                .run_with(|application| {
                    scenario(Link {
                        application,
                        peers,
                        inbox,
                    })
                })
                .await
                .unwrap_or_else(|_| panic!("the observing application starts"));
            let CompletedApplicationWork {
                output: (),
                retirement,
            } = outcome
                .try_into_completed()
                .unwrap_or_else(|_| panic!("the whole observing tree joins"));
            assert!(retirement.cleanup().is_ok());
            let ApplicationParts {
                root: Ok(RootRetirement { retirement, .. }),
                notifications:
                    Ok(ActorNotificationReceipts {
                        termination: Ok(()),
                        retirement: Ok(()),
                    }),
                ..
            } = retirement.into_parts()
            else {
                panic!("the original root remains owned and both notifications return");
            };
            let (root, custody) = end(retirement);
            assert_eq!(root, End::Stopped);
            assert!(custody.child_failures.is_empty());
            tree(custody.descendants)
        })
    }

    #[test]
    fn watch_reacts_once_to_its_own_address_only() {
        let retained = run(|mut link| async move {
            let (watched, bystander) = link.targets().await;
            let observer = link.observe(Observe::Watch(watched)).await;
            link.end(bystander, PeerCommand::Stop).await;
            let before = link.probe_past_reports(observer).await;
            assert_eq!(before, []);
            link.end(watched, PeerCommand::Stop).await;
            let after = link.probe_past_reports(observer).await;
            assert_eq!(after, [(watched, Ok(Exit::Normal))]);
            link.finish().await;
        });
        assert_eq!(
            retained,
            Tree {
                watched: Some(End::Stopped),
                bystander: Some(End::Stopped),
                watcher: Some(End::CancelledByRoot),
                ..Tree::default()
            }
        );
    }

    #[test]
    fn logical_monitor_reports_the_exact_crash_once() {
        let retained = run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let monitor = link.observe(Observe::Monitor(watched)).await;
            link.end(watched, PeerCommand::Panic).await;
            let report = link.stopped().await;
            assert_eq!(report, (monitor, (watched, Err(Crash::Panicked))));
            link.probe_past_reports(monitor).await;
            link.finish().await;
        });
        assert_eq!(
            retained,
            Tree {
                watched: Some(End::Panicked(SCRIPTED_PANIC)),
                bystander: Some(End::CancelledByRoot),
                monitor: Some((End::CancelledByRoot, TerminationObservation::Observed)),
                ..Tree::default()
            }
        );
    }

    /// End the watched peer while a monitor observes the propagator itself, so
    /// the outcome the propagator publishes is read from outside it.
    fn published_by_propagator(
        policy: TerminalPropagationPolicy<MailAddr>,
        ending: PeerCommand,
        expected: std::result::Result<Exit<MailAddr>, Crash>,
    ) -> Tree {
        run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let propagator = link.observe(Observe::Propagate(watched, policy)).await;
            let monitor = link.observe(Observe::Monitor(propagator)).await;
            link.end(watched, ending).await;
            let report = link.stopped().await;
            assert_eq!(report, (monitor, (propagator, expected)));
            link.finish().await;
        })
    }

    fn propagated(watched: End) -> Tree {
        Tree {
            watched: Some(watched),
            bystander: Some(End::CancelledByRoot),
            monitor: Some((End::CancelledByRoot, TerminationObservation::Observed)),
            propagator: Some((
                End::Stopped,
                TerminalPropagationState::Propagated,
                Publication::Published,
            )),
            ..Tree::default()
        }
    }

    #[test]
    fn propagate_all_republishes_a_normal_peer_exit() {
        assert_eq!(
            published_by_propagator(propagate_all, PeerCommand::Stop, Ok(Exit::Normal)),
            propagated(End::Stopped)
        );
    }

    #[test]
    fn propagate_abnormal_republishes_a_peer_crash() {
        assert_eq!(
            published_by_propagator(propagate_abnormal, PeerCommand::Panic, Err(Crash::Panicked)),
            propagated(End::Panicked(SCRIPTED_PANIC))
        );
    }

    #[test]
    fn propagate_abnormal_discharges_a_normal_peer_exit_and_stays_alive() {
        let retained = run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let propagator = link
                .observe(Observe::Propagate(watched, propagate_abnormal))
                .await;
            link.end(watched, PeerCommand::Stop).await;
            link.probe_past_reports(propagator).await;
            link.finish().await;
        });
        assert_eq!(
            retained,
            Tree {
                watched: Some(End::Stopped),
                bystander: Some(End::CancelledByRoot),
                propagator: Some((
                    End::CancelledByRoot,
                    TerminalPropagationState::Discharged,
                    Publication::Absent,
                )),
                ..Tree::default()
            }
        );
    }
}
