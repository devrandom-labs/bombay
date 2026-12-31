//! Live application witnesses for `Task`, logical peer observation and
//! peer-target terminal propagation (CAT-01).

mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

mod task {
    //! `Task` on a running application: one command ends it with one typed fact.

    use crate::application_support::{retired_clean, within};
    use crate::templates::{Inbox, Route, assert_drained, exchange};
    use bombay::lifecycle::{Task, TaskMessage, TaskResult};
    use bombay::prelude::*;

    type Result = TaskResult<u8>;
    type Root = Task<MailAddr, u8, Route<Result>>;

    async fn run_one(command: fn(Route<Result>) -> TaskMessage<u8, Route<Result>>) -> Result {
        let app = App::begin()
            .open()
            .await
            .expect("an application without registrations starts");
        let mut app = app
            .ready()
            .await
            .expect("an application without registrations starts");
        let mut results = app
            .external::<Inbox<Result>>()
            .expect("the result recipient starts");
        let root = app
            .launch(Root::new().stop_on_shutdown())
            .await
            .expect("the task starts");
        let reply_to = results.recipient();
        let task = root.established_recipient();
        let result = within(exchange(&mut results, &task, command(reply_to))).await;
        let termination = within(root.termination()).await;
        assert_eq!(termination, Ok(Exit::Normal));
        let report = retired_clean(app).await;
        let [retired] = report.actors() else {
            panic!("the launched task is the application's only actor");
        };
        assert_eq!(retired.address(), root.address());
        assert_drained(&mut results).await;
        result
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completion_reports_the_owned_result_and_stops() {
        let observed = run_one(|reply_to| TaskMessage::Complete {
            result: 42,
            reply_to,
        })
        .await;
        assert_eq!(observed, TaskResult::Completed(42));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_reports_cancelled_and_stops() {
        let observed = run_one(|reply_to| TaskMessage::Cancel { reply_to }).await;
        assert_eq!(observed, TaskResult::Cancelled);
    }
}

mod peers {
    //! `Watch`, `TerminationMonitor` and peer-target `PropagateTermination`.
    //! Every actor is one `Peer` protocol launched on one application, so each
    //! observer resolves its target by address in its own protocol space.

    use crate::application_support::{retired, within};
    use crate::templates::assert_drained;
    use behavior_actors::{
        PeerStopped, PeerTermination, PropagateTermination, TerminalPropagationPolicy,
        TerminationMonitor, Watch, propagate_abnormal, propagate_all,
    };
    use bombay::actors::ActorExt;
    use bombay::behavior::{
        Become, EstablishedDelivery, EstablishedRecipient, MessageProtocol, Never, NoBirths, Step,
    };
    use bombay::prelude::*;
    use bombay::{ActorFailureAssessment, RetirementAssessment, ShutdownReport};
    use std::panic::panic_any;

    const SCRIPTED_PANIC: u64 = 11;

    type Signals = MessageProtocol<MailAddr, Signal>;
    type Ended = Result<Exit<MailAddr>, Crash>;
    type Observed = (MailAddr, Ended);
    type PeerEndpoint = ActorEndpoint<Peer>;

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

    fn record(peer: &mut Peer, stopped: MailAddr, outcome: &Ended) -> Become {
        peer.seen.push((stopped, *outcome));
        Step::Continue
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

    /// Everything a scenario needs to talk to the launched peers.
    struct Link {
        app: RunningApp,
        sender: ExternalActor<MessageProtocol<MailAddr, Never>>,
        inbox: ExternalActor<Signals>,
    }

    impl Link {
        async fn start() -> Self {
            let app = App::begin()
                .open()
                .await
                .expect("an application without registrations starts");
            let app = app
                .ready()
                .await
                .expect("an application without registrations starts");
            let sender = app
                .external::<MessageProtocol<MailAddr, Never>>()
                .expect("the command sender starts");
            let inbox = app.external::<Signals>().expect("the signal inbox starts");
            Self { app, sender, inbox }
        }

        fn peer(&self, name: Name) -> Peer {
            Peer {
                name,
                signals: self.inbox.recipient(),
                seen: Vec::new(),
            }
        }

        async fn signal(&mut self) -> (MailAddr, Signal) {
            let user = within(self.inbox.receive())
                .await
                .expect("the signal inbox stays open");
            (user.from, user.message)
        }

        /// A launched peer is already published. Its announcement from `init`
        /// carries the address the application gave it.
        async fn announced(&mut self, peer: &PeerEndpoint, expected: Name) {
            let (from, signal) = self.signal().await;
            assert!(
                matches!(signal, Signal::Ready(name) if name == expected),
                "expected {expected:?} to announce itself, got {signal:?}"
            );
            assert_eq!(from, peer.address());
        }

        async fn target(&mut self, name: Name) -> PeerEndpoint {
            let target = self.peer(name).stop_on_shutdown();
            let peer = self.app.launch(target).await.expect("the target starts");
            self.announced(&peer, name).await;
            peer
        }

        async fn watcher(&mut self, target: MailAddr) -> PeerEndpoint {
            let observer = Watch::new(self.peer(Name::Observer), target, record).stop_on_shutdown();
            let peer = self.app.launch(observer).await.expect("the watcher starts");
            self.announced(&peer, Name::Observer).await;
            peer
        }

        async fn monitor(&mut self, target: MailAddr) -> PeerEndpoint {
            let observer = TerminationMonitor::new(self.peer(Name::Observer), target, report)
                .stop_on_shutdown();
            let peer = self.app.launch(observer).await.expect("the monitor starts");
            self.announced(&peer, Name::Observer).await;
            peer
        }

        async fn propagator(
            &mut self,
            target: MailAddr,
            policy: TerminalPropagationPolicy<MailAddr>,
        ) -> PeerEndpoint {
            let observer = PropagateTermination::new(
                self.peer(Name::Observer),
                PeerTermination::new(target),
                policy,
            )
            .stop_on_shutdown();
            let peer = self
                .app
                .launch(observer)
                .await
                .expect("the propagator starts");
            self.announced(&peer, Name::Observer).await;
            peer
        }

        async fn send(&self, to: &PeerEndpoint, command: PeerCommand) {
            let sent = within(self.sender.send(&to.established_recipient(), command)).await;
            assert!(sent.is_ok(), "the live peer admits its command");
        }

        /// Send the command that ends a peer and return how it terminated.
        async fn end(&self, peer: &PeerEndpoint, command: PeerCommand) -> Ended {
            self.send(peer, command).await;
            within(peer.termination()).await
        }

        async fn probe(&mut self, to: &PeerEndpoint) -> Vec<Observed> {
            self.send(to, PeerCommand::Probe).await;
            let (from, signal) = self.signal().await;
            assert_eq!(from, to.address());
            let Signal::Alive(seen) = signal else {
                panic!("expected the probe answer, got {signal:?}");
            };
            seen
        }

        /// A local environment rotates between its mailbox and its observations,
        /// so of two probes in a row the second is answered only after a report
        /// that was already waiting has been handled.
        async fn probe_past_reports(&mut self, to: &PeerEndpoint) -> Vec<Observed> {
            self.probe(to).await;
            self.probe(to).await
        }

        async fn stopped(&mut self) -> (MailAddr, Observed) {
            match self.signal().await {
                (from, Signal::Stopped(observed)) => (from, observed),
                (_, signal) => panic!("expected a stop report, got {signal:?}"),
            }
        }

        /// Shut the application down. No signal beyond the ones the scenario
        /// already read was ever sent.
        async fn finish(mut self) -> ShutdownReport {
            let report = retired(self.app).await;
            assert_drained(&mut self.inbox).await;
            report
        }
    }

    /// The failure assessment of the one established retirement `peer` has in
    /// `report`.
    fn failures(report: &ShutdownReport, peer: &PeerEndpoint) -> ActorFailureAssessment {
        let mut rows = report
            .actors()
            .iter()
            .filter(|actor| actor.address() == peer.address());
        let (Some(row), None) = (rows.next(), rows.next()) else {
            panic!("each launched peer retires exactly once");
        };
        assert_eq!(
            row.retirement().retirement(),
            RetirementAssessment::Established
        );
        row.retirement().failures()
    }

    /// A peer the scenario left running stops normally with the application.
    async fn assert_stopped_by_shutdown(report: &ShutdownReport, peer: &PeerEndpoint) {
        assert_eq!(within(peer.termination()).await, Ok(Exit::Normal));
        assert_eq!(
            failures(report, peer),
            ActorFailureAssessment::NoFailuresFound
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn watch_reacts_once_to_its_own_address_only() {
        let mut link = Link::start().await;
        let watched = link.target(Name::Watched).await;
        let bystander = link.target(Name::Bystander).await;
        let observer = link.watcher(watched.address()).await;
        let bystander_ended = link.end(&bystander, PeerCommand::Stop).await;
        assert_eq!(bystander_ended, Ok(Exit::Normal));
        let before = link.probe_past_reports(&observer).await;
        assert_eq!(before, []);
        let watched_ended = link.end(&watched, PeerCommand::Stop).await;
        assert_eq!(watched_ended, Ok(Exit::Normal));
        let after = link.probe_past_reports(&observer).await;
        assert_eq!(after, [(watched.address(), Ok(Exit::Normal))]);
        let report = link.finish().await;
        assert_eq!(report.actors().len(), 3);
        assert_eq!(
            failures(&report, &watched),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_eq!(
            failures(&report, &bystander),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_stopped_by_shutdown(&report, &observer).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn logical_monitor_reports_the_exact_crash_once() {
        let mut link = Link::start().await;
        let watched = link.target(Name::Watched).await;
        let bystander = link.target(Name::Bystander).await;
        let monitor = link.monitor(watched.address()).await;
        let ended = link.end(&watched, PeerCommand::Panic).await;
        assert_eq!(ended, Err(Crash::Panicked));
        let reported = link.stopped().await;
        assert_eq!(
            reported,
            (monitor.address(), (watched.address(), Err(Crash::Panicked)))
        );
        let alive = link.probe_past_reports(&monitor).await;
        assert_eq!(alive, []);
        let report = link.finish().await;
        assert_eq!(report.actors().len(), 3);
        assert_eq!(
            failures(&report, &watched),
            ActorFailureAssessment::FailuresFound
        );
        assert_stopped_by_shutdown(&report, &bystander).await;
        assert_stopped_by_shutdown(&report, &monitor).await;
    }

    /// What the report holds for the watched peer and for its propagator.
    #[derive(Debug, PartialEq, Eq)]
    struct Propagation {
        watched: ActorFailureAssessment,
        propagator: ActorFailureAssessment,
    }

    /// A propagator of the watched peer, and a monitor of that propagator.
    struct Propagating {
        link: Link,
        watched: PeerEndpoint,
        bystander: PeerEndpoint,
        propagator: PeerEndpoint,
        monitor: PeerEndpoint,
    }

    async fn propagating(policy: TerminalPropagationPolicy<MailAddr>) -> Propagating {
        let mut link = Link::start().await;
        let watched = link.target(Name::Watched).await;
        let bystander = link.target(Name::Bystander).await;
        let propagator = link.propagator(watched.address(), policy).await;
        let monitor = link.monitor(propagator.address()).await;
        Propagating {
            link,
            watched,
            bystander,
            propagator,
            monitor,
        }
    }

    /// End the watched peer while a monitor observes the propagator itself, so
    /// the outcome the propagator publishes is read from outside it.
    async fn published_by_propagator(
        policy: TerminalPropagationPolicy<MailAddr>,
        ending: PeerCommand,
        expected: Ended,
    ) -> Propagation {
        let Propagating {
            mut link,
            watched,
            bystander,
            propagator,
            monitor,
        } = propagating(policy).await;
        // The propagator republishes exactly how the watched peer ended.
        let ended = link.end(&watched, ending).await;
        assert_eq!(ended, expected);
        let reported = link.stopped().await;
        assert_eq!(
            reported,
            (monitor.address(), (propagator.address(), expected))
        );
        assert_eq!(within(propagator.termination()).await, expected);
        let report = link.finish().await;
        assert_eq!(report.actors().len(), 4);
        assert_stopped_by_shutdown(&report, &bystander).await;
        assert_stopped_by_shutdown(&report, &monitor).await;
        Propagation {
            watched: failures(&report, &watched),
            propagator: failures(&report, &propagator),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_all_republishes_a_normal_peer_exit() {
        assert_eq!(
            published_by_propagator(propagate_all, PeerCommand::Stop, Ok(Exit::Normal)).await,
            Propagation {
                watched: ActorFailureAssessment::NoFailuresFound,
                propagator: ActorFailureAssessment::NoFailuresFound,
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_abnormal_republishes_a_peer_crash() {
        assert_eq!(
            published_by_propagator(propagate_abnormal, PeerCommand::Panic, Err(Crash::Panicked))
                .await,
            // The propagator ends with the peer's crash as its own termination,
            // but nothing it owns failed: only the panicking peer reports one.
            Propagation {
                watched: ActorFailureAssessment::FailuresFound,
                propagator: ActorFailureAssessment::NoFailuresFound,
            }
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn propagate_abnormal_discharges_a_normal_peer_exit_and_stays_alive() {
        let mut link = Link::start().await;
        let watched = link.target(Name::Watched).await;
        let bystander = link.target(Name::Bystander).await;
        let propagator = link.propagator(watched.address(), propagate_abnormal).await;
        let ended = link.end(&watched, PeerCommand::Stop).await;
        assert_eq!(ended, Ok(Exit::Normal));
        let alive = link.probe_past_reports(&propagator).await;
        assert_eq!(alive, []);
        let report = link.finish().await;
        assert_eq!(report.actors().len(), 3);
        assert_eq!(
            failures(&report, &watched),
            ActorFailureAssessment::NoFailuresFound
        );
        assert_stopped_by_shutdown(&report, &bystander).await;
        assert_stopped_by_shutdown(&report, &propagator).await;
    }
}
