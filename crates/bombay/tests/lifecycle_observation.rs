//! Live `Application` witnesses for `Task`, logical peer observation and
//! peer-target terminal propagation (CAT-01).

mod application_support;

use std::time::Duration;

const BOUND: Duration = Duration::from_secs(5);

mod task {
    //! `Task` through `Application`: one command ends it with one typed fact.

    use super::BOUND;
    use crate::application_support::current_thread_host;
    use behavior_actors::TaskState;
    use bombay::behavior::{EstablishedRecipient, MessageProtocol};
    use bombay::lifecycle::{Task, TaskMessage, TaskResult};
    use bombay::prelude::*;
    use bombay::{ApplicationScope, CompletedApplicationWork};
    use tokio::time::timeout;

    type Results = MessageProtocol<MailAddr, TaskResult<u8>>;
    type Command = TaskMessage<u8, EstablishedRecipient<Results>>;
    type Root = Task<MailAddr, u8, EstablishedRecipient<Results>>;

    fn run_one(
        command: fn(EstablishedRecipient<Results>) -> Command,
    ) -> (TaskResult<u8>, TaskState) {
        let host = current_thread_host();
        host.block_on(async {
            let scope = ApplicationScope::new();
            let mut results = scope
                .external::<Results>()
                .expect("the result recipient starts");
            let outcome = timeout(
                BOUND,
                scope
                    .with_root(Root::new())
                    .run_with(|application| async move {
                        let sender = application
                            .sender()
                            .expect("the application allocates an external sender");
                        let sent = sender.send(command(results.recipient())).await;
                        assert!(sent.is_ok(), "the pending task admits its one command");
                        let result = results.receive().await.expect("the task reports");
                        let termination = application.termination().await;
                        assert_eq!(termination, Ok(Exit::Normal));
                        results.close_admission();
                        let extra = results.receive().await;
                        assert!(extra.is_none(), "the task reports exactly once");
                        result.message
                    }),
            )
            .await
            .expect("the task ends within its bound")
            .unwrap_or_else(|_| panic!("the task application starts"));
            let CompletedApplicationWork {
                output: result,
                retirement,
            } = outcome
                .try_into_completed()
                .unwrap_or_else(|_| panic!("the stopped task joins"));
            let RootRetirement {
                retirement: root, ..
            } = retirement
                .retirement()
                .as_ref()
                .expect("the original root remains owned");
            let state = root.behavior().expect("the task is retained").state();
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
    use behavior_actors::{
        PeerStopped, PeerTermination, PropagateTermination, TerminalPropagationPolicy,
        TerminalPropagationState, TerminationMonitor, Watch, propagate_abnormal, propagate_all,
    };
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Behavior, ChildChoice, CreateChild, CreationSequence, Creations, EstablishedDelivery,
        EstablishedRecipient, MessageProtocol, Never, NoBirths,
    };
    use bombay::prelude::*;
    use bombay::{
        ActorRetirement, ActorSpace, ApplicationHandle, ApplicationParts, ApplicationScope,
        CompletedApplicationWork, ExternalActor, Hosts, RootRetirement,
    };
    use std::future::Future;
    use std::panic::panic_any;
    use std::sync::{Arc, Mutex};
    use tokio::sync::Notify;
    use tokio::time::timeout;

    const SCRIPTED_PANIC: u64 = 11;

    type Signals = MessageProtocol<MailAddr, Signal>;
    type Observed = (MailAddr, Result<Exit<MailAddr>, Crash>);

    #[derive(Debug)]
    enum Signal {
        Ready(Name),
        Alive,
        Stopped(Observed),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Name {
        Watched,
        Bystander,
        Observer,
    }

    #[derive(Default)]
    struct Watching {
        seen: Mutex<Vec<Observed>>,
        reacted: Notify,
    }

    struct Peer {
        name: Name,
        signals: EstablishedRecipient<Signals>,
        watching: Arc<Watching>,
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
                PeerCommand::Probe => Ok(self.signal(Signal::Alive)),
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
        outcome: &Result<Exit<MailAddr>, Crash>,
    ) -> bombay::behavior::Become {
        peer.watching
            .seen
            .lock()
            .expect("the observations are not poisoned")
            .push((stopped, *outcome));
        peer.watching.reacted.notify_one();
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
        watching: Arc<Watching>,
        creations: CreationSequence,
    }

    impl Parent {
        fn peer(&self, name: Name) -> Peer {
            Peer {
                name,
                signals: self.signals.clone(),
                watching: Arc::clone(&self.watching),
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
        watching: Arc<Watching>,
    }

    impl Link {
        async fn signal(&mut self) -> (MailAddr, Signal) {
            let user = timeout(BOUND, self.inbox.receive())
                .await
                .expect("a signal arrives within its bound")
                .expect("the signal inbox stays open");
            (user.from, user.message)
        }

        async fn ready(&mut self, expected: Name) -> MailAddr {
            let (from, signal) = self.signal().await;
            assert!(
                matches!(signal, Signal::Ready(name) if name == expected),
                "expected {expected:?} to announce itself, got {signal:?}"
            );
            from
        }

        /// The two targets announce themselves in no particular order.
        async fn targets(&mut self) -> (MailAddr, MailAddr) {
            let first = self.signal().await;
            let second = self.signal().await;
            match (first, second) {
                (
                    (watched, Signal::Ready(Name::Watched)),
                    (other, Signal::Ready(Name::Bystander)),
                )
                | (
                    (other, Signal::Ready(Name::Bystander)),
                    (watched, Signal::Ready(Name::Watched)),
                ) => (watched, other),
                unexpected => panic!("both targets announce themselves once: {unexpected:?}"),
            }
        }

        async fn send(&mut self, to: MailAddr, command: PeerCommand) {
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

        /// A peer takes its first command only after its `init` effects were
        /// interpreted, so the answer proves its observation is installed.
        async fn probe(&mut self, to: MailAddr) {
            self.send(to, PeerCommand::Probe).await;
            let (from, signal) = self.signal().await;
            assert_eq!(from, to);
            assert!(matches!(signal, Signal::Alive), "got {signal:?}");
        }

        async fn observe(&mut self, observe: Observe) -> MailAddr {
            let sender = self
                .application
                .sender()
                .expect("the application allocates an external sender");
            let sent = sender.send(observe).await;
            assert!(sent.is_ok(), "the root admits the observation command");
            let observer = self.ready(Name::Observer).await;
            self.probe(observer).await;
            observer
        }

        async fn stopped(&mut self) -> (MailAddr, Observed) {
            match self.signal().await {
                (from, Signal::Stopped(observed)) => (from, observed),
                (_, signal) => panic!("expected a stop report, got {signal:?}"),
            }
        }

        async fn finish(mut self) {
            assert_eq!(self.application.shutdown(), Ok(()));
            let termination = timeout(BOUND, self.application.termination())
                .await
                .expect("the root stops within its bound");
            assert_eq!(termination, Ok(Exit::Normal));
            self.inbox.close_admission();
            let extra = self.inbox.receive().await;
            assert!(extra.is_none(), "no further signal was sent: {extra:?}");
        }
    }

    /// Run one scenario and return what it observed with the retained custody.
    fn run<Scenario, Running>(
        scenario: Scenario,
    ) -> (Running::Output, Vec<observation::RootRetirements>)
    where
        Scenario: FnOnce(Link) -> Running,
        Running: Future,
    {
        current_thread_host().block_on(async {
            let scope = ApplicationScope::new();
            let inbox = scope
                .external::<Signals>()
                .expect("the signal inbox starts");
            let watching = Arc::new(Watching::default());
            let parent = Parent {
                signals: inbox.recipient(),
                watching: Arc::clone(&watching),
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
                        watching,
                    })
                })
                .await
                .unwrap_or_else(|_| panic!("the observing application starts"));
            let CompletedApplicationWork { output, retirement } = outcome
                .try_into_completed()
                .unwrap_or_else(|_| panic!("the whole observing tree joins"));
            assert!(retirement.cleanup().is_ok());
            let ApplicationParts {
                root: Ok(RootRetirement { retirement, .. }),
                ..
            } = retirement.into_parts()
            else {
                panic!("the original root remains owned");
            };
            let ActorRetirement::Retained { custody, .. } = retirement else {
                panic!("the root keeps its custody");
            };
            (output, custody.descendants)
        })
    }

    /// The propagator's retained state and whether it published a terminal report.
    fn propagation(
        descendants: Vec<observation::RootRetirements>,
    ) -> (TerminalPropagationState, Publication) {
        let mut found = None;
        for member in descendants {
            if let observation::RootRetirements::Propagator { retirement, .. } = member {
                let ActorRetirement::Retained { custody, .. } = *retirement else {
                    panic!("the propagator keeps its custody");
                };
                let publication = match custody.terminal_report {
                    Some(Ok(())) => Publication::Published,
                    None => Publication::Absent,
                    Some(Err(_)) => panic!("the terminal report publication was refused"),
                };
                found = Some((custody.behavior.state(), publication));
            }
        }
        found.expect("the propagator retires inside the root")
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Publication {
        Published,
        Absent,
    }

    #[test]
    fn watch_reacts_once_to_its_own_address_only() {
        let ((watched, seen), _) = run(|mut link| async move {
            let (watched, bystander) = link.targets().await;
            let observer = link.observe(Observe::Watch(watched)).await;
            link.send(bystander, PeerCommand::Stop).await;
            link.probe(observer).await;
            link.send(watched, PeerCommand::Stop).await;
            timeout(BOUND, link.watching.reacted.notified())
                .await
                .expect("the watched stop reaches the reaction");
            link.probe(observer).await;
            let watching = Arc::clone(&link.watching);
            link.finish().await;
            let seen = watching
                .seen
                .lock()
                .expect("the observations are not poisoned")
                .clone();
            (watched, seen)
        });
        assert_eq!(seen, [(watched, Ok(Exit::Normal))]);
    }

    #[test]
    fn logical_monitor_reports_the_exact_crash_once() {
        run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let monitor = link.observe(Observe::Monitor(watched)).await;
            link.send(watched, PeerCommand::Panic).await;
            let report = link.stopped().await;
            assert_eq!(report, (monitor, (watched, Err(Crash::Panicked))));
            link.probe(monitor).await;
            link.finish().await;
        });
    }

    /// Stop the watched peer while a monitor observes the propagator itself, so
    /// the outcome the propagator publishes is read from outside it.
    fn published_by_propagator(
        policy: TerminalPropagationPolicy<MailAddr>,
        ending: PeerCommand,
        expected: Result<Exit<MailAddr>, Crash>,
    ) -> (TerminalPropagationState, Publication) {
        let ((), descendants) = run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let propagator = link.observe(Observe::Propagate(watched, policy)).await;
            let monitor = link.observe(Observe::Monitor(propagator)).await;
            link.send(watched, ending).await;
            let report = link.stopped().await;
            assert_eq!(report, (monitor, (propagator, expected)));
            link.finish().await;
        });
        propagation(descendants)
    }

    #[test]
    fn propagate_all_republishes_a_normal_peer_exit() {
        assert_eq!(
            published_by_propagator(propagate_all, PeerCommand::Stop, Ok(Exit::Normal)),
            (TerminalPropagationState::Propagated, Publication::Published)
        );
    }

    #[test]
    fn propagate_abnormal_republishes_a_peer_crash() {
        assert_eq!(
            published_by_propagator(propagate_abnormal, PeerCommand::Panic, Err(Crash::Panicked)),
            (TerminalPropagationState::Propagated, Publication::Published)
        );
    }

    #[test]
    fn propagate_abnormal_discharges_a_normal_peer_exit_and_stays_alive() {
        let ((), descendants) = run(|mut link| async move {
            let (watched, _) = link.targets().await;
            let propagator = link
                .observe(Observe::Propagate(watched, propagate_abnormal))
                .await;
            let monitor = link.observe(Observe::Monitor(watched)).await;
            link.send(watched, PeerCommand::Stop).await;
            let report = link.stopped().await;
            assert_eq!(report, (monitor, (watched, Ok(Exit::Normal))));
            // Both observers were told by the same publication; the yields let the
            // propagator take its report before the probe.
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
            link.probe(propagator).await;
            link.finish().await;
        });
        assert_eq!(
            propagation(descendants),
            (TerminalPropagationState::Discharged, Publication::Absent)
        );
    }
}
