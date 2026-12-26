//! The simulated service accepts owned native store inputs, separately from host lifetime.

use core::num::{NonZeroU64, NonZeroUsize};
use core::time::Duration;
use std::io;
use std::sync::Arc;

use bombay_durable_drivers::memory::{InMemoryAllPos, InMemoryStore};
use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::inbox::{CommandCommit, CommandReceipt, GuardedCommit, PolicyInbox};
use mnesis_store::{AppendError, RawEventStore, Store, StreamKey};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc;

use crate::durable::placement::{
    AdmissionRefusal, AssignmentRequest, Assignments, FenceRefusal, Holder, Ownership,
};
use crate::durable::{
    Accepted, AssignedKeys, AuthorityError, DurableRequest, HostingEpoch, Resolution,
};
use crate::entity::durable::{Answer, DurableCall, DurableEntity};
use crate::entity::{DirectoryConfig, EntityCapacity};
use crate::ports::identity::ProtocolName;
use crate::ports::transport::Endpoint;
use crate::testing::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, ScenarioEvent, ScenarioInput, SimHost,
};

use super::native::assignment::Authority;
use super::native::inbox::{Cursor, Fault, Observed, Pending};
use super::native::{
    CHANGE, FIRST, Wallet, assigned, command, entity, execute, namespace, offer, scoped_local,
};
use super::{CallEntity, Gate, Live};

mod planned;

type Request = DurableRequest<Wallet<String>>;
type Outcome = Resolution<Wallet<String>>;
type Response = Answer<Request, Outcome>;

enum Command {
    Run(Request),
    Pump,
}

#[derive(Clone)]
struct Configuration {
    store: Store<Observed>,
    owner: Authority,
}

struct Host {
    runtime: Runtime,
    input: mpsc::Sender<Request>,
    output: mpsc::Receiver<Response>,
}

impl SimHost for Host {
    type Config = Configuration;
    type Input = Command;
    type Observation = Response;
    type StartupError = io::Error;

    fn boot(
        config: &Configuration,
        endpoint: &Endpoint,
        _: Duration,
    ) -> Result<Self, Self::StartupError> {
        let runtime = Builder::new_current_thread().build()?;
        let (input, mut requests) = mpsc::channel(1);
        let (answers, output) = mpsc::channel(1);
        let scope = namespace()
            .placement(&entity("wallet"))
            .expect("simulated deployment");
        let identity = crate::entity::HostIdentity {
            deployment: scope.deployment,
            holder: Holder {
                node: endpoint.node().clone(),
                runtime: endpoint.session().clone(),
            },
        };
        let port = assigned(
            config.store.clone(),
            namespace(),
            config.owner.clone(),
            AssignedKeys::Shared,
        );
        let definition = DurableEntity::new(port);
        drop(runtime.spawn(async move {
            let live = Live::start_family(
                definition,
                DirectoryConfig::default(),
                EntityCapacity::standard(),
                Some(identity),
            )
            .await;
            let wallet = live.family().entity("wallet".to_owned());
            while let Some(request) = requests.recv().await {
                let response = wallet
                    .call(&live, |reply| DurableCall::new(request, reply))
                    .await
                    .expect("native simulator call");
                assert!(answers.try_send(response).is_ok(), "one answer per turn");
            }
            live.shut_down().await;
        }));
        Ok(Self {
            runtime,
            input,
            output,
        })
    }

    fn advance(&mut self, input: HostInput<Command>, step: &mut HostStep<'_, Response>) {
        if let HostInput::Local(Command::Run(request)) = input {
            assert!(
                self.input.try_send(request).is_ok(),
                "one selected request per turn"
            );
        }
        self.runtime.block_on(async {
            for _ in 0..32 {
                tokio::task::yield_now().await;
            }
        });
        while let Ok(answer) = self.output.try_recv() {
            step.observe(answer);
        }
    }
}

const HOST: HostId = HostId::new(0);
const REPLACEMENT: HostId = HostId::new(1);

struct Scenario {
    hosts: ClusterSimulator<Host>,
    raw: Store<InMemoryStore>,
    before: Arc<Gate>,
    service: mpsc::Receiver<Pending>,
    controller: Runtime,
    stream: StreamKey,
    owner: Authority,
    endpoints: [Option<Endpoint>; 2],
}

impl Scenario {
    fn boot() -> Self {
        let raw = InMemoryStore::new().into_store();
        let before = Gate::closed();
        let (submit, service) = mpsc::channel(1);
        let mut observed = Observed::new(raw.clone());
        observed.before_submit = Some(Arc::clone(&before));
        observed.gate = Some(submit.clone());
        let store = Store::new(observed);
        let mut replacement = Observed::new(raw.clone());
        replacement.gate = Some(submit);
        let controller = Builder::new_current_thread()
            .build()
            .expect("service controller");
        let namespace = namespace();
        let id = entity("wallet");
        let stream = namespace.stream(&id);
        let administration = scoped_local(store.clone(), namespace);
        let _revision = controller
            .block_on(administration.advance(&id, FIRST, None))
            .expect("persist policy");
        let owner = Authority::new("wallet", "controller", Ownership::Unassigned).live();
        let configs = vec![
            Configuration {
                store,
                owner: owner.clone(),
            },
            Configuration {
                store: Store::new(replacement),
                owner: owner.clone(),
            },
        ];
        let hosts = ClusterSimulator::new(configs, NonZeroUsize::MIN).expect("two hosts");
        let mut scenario = Self {
            hosts,
            raw,
            before,
            service,
            controller,
            stream,
            owner,
            endpoints: [None, None],
        };
        scenario.start();
        scenario
    }

    fn turn(&mut self, input: Command) -> Vec<Response> {
        self.turn_on(HOST, input)
    }

    fn turn_on(&mut self, host: HostId, input: Command) -> Vec<Response> {
        self.hosts
            .advance(ScenarioInput::Local { host, input })
            .expect("live host turn")
            .into_iter()
            .filter_map(|event| match event {
                ScenarioEvent::Observed { observation, .. } => Some(observation),
                _ => None,
            })
            .collect()
    }

    fn crash(&mut self) {
        let _crashed = self
            .hosts
            .advance(ScenarioInput::Crash(HOST))
            .expect("drop only the host");
    }

    fn start(&mut self) {
        self.start_on(HOST);
    }

    fn start_on(&mut self, host: HostId) {
        let started = self
            .hosts
            .advance(ScenarioInput::Start(host))
            .expect("fresh session boots");
        let [ScenarioEvent::Started { endpoint, .. }] = started.as_slice() else {
            panic!("the simulator identifies the exact boot endpoint");
        };
        if let Some(previous) = self.endpoints[Self::slot(host)].replace(endpoint.clone()) {
            assert_eq!(previous.node(), endpoint.node());
            assert_ne!(previous.session(), endpoint.session());
        }
    }

    fn slot(host: HostId) -> usize {
        usize::try_from(host.get()).expect("simulated host index")
    }

    fn holder(&self, host: HostId) -> Holder {
        let endpoint = self.endpoints[Self::slot(host)]
            .as_ref()
            .expect("simulated boot");
        Holder {
            node: endpoint.node().clone(),
            runtime: endpoint.session().clone(),
        }
    }

    fn assert_installed_boot(&self) {
        self.assert_installed(HOST);
    }

    fn assert_installed(&self, host: HostId) {
        let endpoint = self.endpoints[Self::slot(host)]
            .as_ref()
            .expect("simulated boot");
        let installed = self
            .owner
            .installed_holder()
            .expect("confirmed simulator writer");
        assert_eq!(&installed.node, endpoint.node());
        assert_eq!(&installed.runtime, endpoint.session());
    }

    fn execute(&mut self, discriminator: u128) {
        let replies = self.turn(Command::Run(execute(
            offer(FIRST, discriminator, CHANGE),
            &Arc::default(),
        )));
        assert!(replies.is_empty(), "the caller awaits the backend");
    }

    fn submit(&mut self) -> Pending {
        self.before.release.add_permits(1);
        self.execute(8);
        self.assert_installed_boot();
        self.service
            .try_recv()
            .expect("the service owns the exact submitted write")
    }

    fn transfer(&mut self) -> NonZeroU64 {
        self.start();
        self.execute(10);
        self.assert_installed_boot();
        let read = self
            .controller
            .block_on(self.raw.raw().read_policy(&self.stream, None))
            .expect("native successor epoch");
        let epoch = read.epoch.expect("assigned epoch");
        assert_eq!(epoch.get(), 2);
        assert!(
            self.service.try_recv().is_err(),
            "the successor has only installed its claim"
        );
        self.crash();
        epoch
    }

    fn event_count(&self) -> usize {
        self.controller.block_on(async {
            self.raw
                .raw()
                .read_stream(&self.stream, Version::INITIAL)
                .await
                .expect("history")
                .try_collect::<Vec<_>>()
                .await
                .expect("readable events")
                .len()
        })
    }

    fn recover(&mut self) -> Outcome {
        let answers = self.turn(Command::Run(DurableRequest::Recover(command(CHANGE))));
        let Ok([Answer::Outcome(answer)]) = <[Response; 1]>::try_from(answers) else {
            panic!("cold recovery returns one original observation");
        };
        answer
    }

    fn ask(&mut self, host: HostId, request: Request) -> Outcome {
        let answers = self.turn_on(host, Command::Run(request));
        let Ok([Answer::Outcome(answer)]) = <[Response; 1]>::try_from(answers) else {
            panic!("the host answers the request within its turn");
        };
        answer
    }

    fn pump(&mut self, host: HostId) -> Outcome {
        let answers = self.turn_on(host, Command::Pump);
        let Ok([Answer::Outcome(answer)]) = <[Response; 1]>::try_from(answers) else {
            panic!("the host answers its acknowledged write");
        };
        answer
    }

    fn stream_epoch(&self) -> Option<u64> {
        self.controller
            .block_on(self.raw.raw().read_policy(&self.stream, None))
            .expect("native stream epoch")
            .epoch
            .map(NonZeroU64::get)
    }

    fn commit_lost_acknowledgement(&mut self) -> CommandReceipt<Cursor> {
        let Pending { write, ack } = self.submit();
        let committed = self.controller.block_on(write.apply(self.raw.raw()));
        let Ok(GuardedCommit::Checked(CommandCommit::Committed(receipt))) = committed else {
            panic!("the service owns the one accepted operation");
        };
        drop(ack);
        let uncertain = self.pump(HOST);
        assert!(matches!(
            uncertain,
            Resolution::Uncertain(AppendError::Store(cause))
                if matches!(cause.downcast_ref(), Some(Fault::Lost(_)))
        ));
        receipt
    }

    fn commit_fresh(&mut self, host: HostId) -> Outcome {
        let replies = self.turn_on(
            host,
            Command::Run(execute(offer(FIRST, 10, CHANGE), &Arc::default())),
        );
        assert!(replies.is_empty(), "the caller awaits the backend");
        let Pending { write, ack } = self
            .service
            .try_recv()
            .expect("the service owns the fresh write");
        let committed = self.controller.block_on(write.apply(self.raw.raw()));
        assert!(matches!(
            committed,
            Ok(GuardedCommit::Checked(CommandCommit::Committed(_)))
        ));
        let delivered = ack.send(committed);
        assert!(delivered.is_ok(), "the caller awaits the store");
        self.pump(host)
    }

    fn supersede_without_transfer(&self, successor: &Holder) {
        let scope = namespace()
            .placement(&entity("wallet"))
            .expect("placement scope");
        let family = ProtocolName::try_from(Box::<str>::from("wallet")).expect("family");
        let id = "wallet".to_owned();
        let assignment = self
            .controller
            .block_on(self.owner.reserve(AssignmentRequest {
                id: &id,
                scope: &scope,
                family: &family,
                holder: successor,
            }))
            .expect("the authority reserves the successor");
        let reserved = assignment.target().epoch;
        assert_eq!(reserved, successor_epoch());
        let claim = self
            .controller
            .block_on(Assignments::<String>::confirm(
                &self.owner,
                assignment,
                reserved,
            ))
            .expect("the authority installs the successor");
        assert_eq!(&claim.holder, successor);
    }
}

fn successor_epoch() -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(2).expect("positive"))
}

fn original(recovered: &Outcome, receipt: CommandReceipt<Cursor>) {
    let Resolution::Recovered { accepted, version } = recovered else {
        panic!("recovered original receipt")
    };
    assert_eq!(*version, receipt.version);
    assert_eq!(receipt.version, Some(Version::INITIAL));
    assert_eq!(receipt.position, Some(Cursor::at(InMemoryAllPos::INITIAL)));
    assert_eq!(*accepted, Accepted::Changed(()));
}

#[test]
fn a_crash_before_service_acceptance_leaves_no_record_or_effect() {
    let mut scenario = Scenario::boot();
    scenario.execute(8);
    assert_eq!(
        scenario.before.calls(),
        1,
        "the host is paused before its handoff"
    );
    assert!(matches!(
        scenario.service.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    scenario.crash();
    scenario.start();
    assert!(matches!(scenario.recover(), Resolution::Missing));
    assert_eq!(scenario.event_count(), 0);
}

#[test]
fn an_accepted_write_crosses_the_crash_and_can_win_before_transfer() {
    let mut scenario = Scenario::boot();
    let Pending { write, ack } = scenario.submit();
    scenario.crash();
    let committed = scenario
        .controller
        .block_on(write.apply(scenario.raw.raw()));
    let Ok(GuardedCommit::Checked(CommandCommit::Committed(receipt))) = committed else {
        panic!("the old write wins before the successor transfer");
    };
    assert!(ack.send(committed).is_err(), "the old caller is gone");
    let _epoch = scenario.transfer();
    scenario.start();
    original(&scenario.recover(), receipt);
    assert_eq!(scenario.event_count(), 1);
}

#[test]
fn an_accepted_write_loses_after_the_successor_transfer() {
    let mut scenario = Scenario::boot();
    let Pending { write, ack } = scenario.submit();
    scenario.crash();
    let epoch = scenario.transfer();
    let committed = scenario
        .controller
        .block_on(write.apply(scenario.raw.raw()));
    assert!(
        matches!(committed, Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current: Some(current) })) if current == epoch)
    );
    assert!(ack.send(committed).is_err(), "the old caller is gone");
    scenario.start();
    assert!(matches!(scenario.recover(), Resolution::Missing));
    assert_eq!(scenario.event_count(), 0);
}

#[test]
fn a_lost_acknowledgement_preserves_the_original_receipt() {
    let mut scenario = Scenario::boot();
    let Pending { write, ack } = scenario.submit();
    let committed = scenario
        .controller
        .block_on(write.apply(scenario.raw.raw()));
    let Ok(GuardedCommit::Checked(CommandCommit::Committed(receipt))) = committed else {
        panic!("the service owns the one accepted operation");
    };
    drop(ack);
    let answers = scenario.turn(Command::Pump);
    let [Answer::Outcome(answer)] = answers.as_slice() else {
        panic!("the live host retains its lost acknowledgement");
    };
    assert!(matches!(
        answer,
        Resolution::Uncertain(AppendError::Store(cause))
            if matches!(cause.downcast_ref(), Some(Fault::Lost(_)))
    ));
    scenario.crash();
    scenario.start();
    original(&scenario.recover(), receipt);
    assert_eq!(scenario.event_count(), 1);
}

#[test]
fn a_cold_replacement_retry_recovers_the_original_before_any_claim() {
    let mut scenario = Scenario::boot();
    let receipt = scenario.commit_lost_acknowledgement();
    scenario.crash();
    scenario.start_on(REPLACEMENT);
    let retried = scenario.ask(
        REPLACEMENT,
        execute(offer(FIRST, 8, CHANGE), &Arc::default()),
    );
    original(&retried, receipt);
    assert_eq!(scenario.event_count(), 1);
    assert_eq!(scenario.stream_epoch(), Some(1));
    assert!(
        scenario.owner.pending().is_none(),
        "the retry reserved nothing"
    );
    scenario.assert_installed(HOST);
    let Resolution::Committed { version, .. } = scenario.commit_fresh(REPLACEMENT) else {
        panic!("the replacement commits its first fresh command");
    };
    assert_eq!(version, Version::INITIAL.next());
    scenario.assert_installed(REPLACEMENT);
    assert_eq!(scenario.stream_epoch(), Some(2));
    assert_eq!(scenario.event_count(), 2);
}

#[test]
fn a_warm_replacement_retry_recovers_the_original_under_its_own_epoch() {
    let mut scenario = Scenario::boot();
    let receipt = scenario.commit_lost_acknowledgement();
    scenario.crash();
    scenario.start_on(REPLACEMENT);
    let Resolution::Activated(epoch) = scenario.ask(REPLACEMENT, DurableRequest::Activate) else {
        panic!("the replacement activates its writer");
    };
    assert_eq!(epoch.get().get(), 2);
    scenario.assert_installed(REPLACEMENT);
    let retried = scenario.ask(
        REPLACEMENT,
        execute(offer(FIRST, 8, CHANGE), &Arc::default()),
    );
    original(&retried, receipt);
    assert_eq!(scenario.event_count(), 1);
    assert_eq!(scenario.stream_epoch(), Some(2));
}

#[test]
fn a_paused_superseded_submit_is_refused_by_the_store_and_drains_its_writer() {
    let mut scenario = Scenario::boot();
    scenario.execute(8);
    assert_eq!(
        scenario.before.calls(),
        1,
        "the old host pauses before submit"
    );
    scenario.start_on(REPLACEMENT);
    let Resolution::Activated(successor) = scenario.ask(REPLACEMENT, DurableRequest::Activate)
    else {
        panic!("the replacement activates its writer");
    };
    assert_eq!(successor.get().get(), 2);
    let Resolution::Committed { version, .. } = scenario.commit_fresh(REPLACEMENT) else {
        panic!("the replacement commits while the old host is paused");
    };
    assert_eq!(version, Some(Version::INITIAL));
    assert_eq!(scenario.event_count(), 1);
    scenario.before.release.add_permits(1);
    let resumed = scenario.turn(Command::Pump);
    assert!(resumed.is_empty(), "the old write awaits the store");
    let Pending { write, ack } = scenario
        .service
        .try_recv()
        .expect("the old host submits its stale write");
    assert_eq!(write.epoch.get(), 1);
    let committed = scenario
        .controller
        .block_on(write.apply(scenario.raw.raw()));
    let Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current })) = committed else {
        panic!("the store refuses the stale epoch");
    };
    assert_eq!(current.map(NonZeroU64::get), Some(2));
    let delivered = ack.send(committed);
    assert!(delivered.is_ok(), "the old caller awaits the store");
    let Resolution::Authority(AuthorityError::Stale { offered, current }) = scenario.pump(HOST)
    else {
        panic!("the old host reports its stale authority");
    };
    assert_eq!(
        (offered, current),
        (HostingEpoch::new(NonZeroU64::MIN), Some(successor))
    );
    let Resolution::HostingEpoch(held) = scenario.ask(HOST, DurableRequest::HostingEpoch) else {
        panic!("the old host reports its writer");
    };
    assert_eq!(held, None, "the stale writer drained");
    assert_eq!(scenario.event_count(), 1);
}

#[test]
fn a_writer_superseded_before_any_stream_transfer_is_blocked_at_admission() {
    let mut scenario = Scenario::boot();
    let Resolution::Activated(writer) = scenario.ask(HOST, DurableRequest::Activate) else {
        panic!("the old host activates its writer");
    };
    assert_eq!(writer, HostingEpoch::new(NonZeroU64::MIN));
    scenario.start_on(REPLACEMENT);
    let successor = scenario.holder(REPLACEMENT);
    scenario.supersede_without_transfer(&successor);
    assert_eq!(scenario.stream_epoch(), Some(1));
    let refused = scenario.ask(HOST, execute(offer(FIRST, 8, CHANGE), &Arc::default()));
    let Resolution::Authority(AuthorityError::Blocked { reason, authority }) = refused else {
        panic!("the superseded writer is blocked at admission");
    };
    assert_eq!(reason, AdmissionRefusal::LeaseEnded);
    let Err(FenceRefusal::Epoch(mismatch)) = authority else {
        panic!("the authority fences the superseded claim by epoch");
    };
    assert_eq!(
        (mismatch.offered(), mismatch.current()),
        (writer, Some(successor_epoch()))
    );
    assert_eq!(scenario.before.calls(), 0, "the old host never submits");
    let queued = scenario.service.try_recv();
    assert!(matches!(queued, Err(mpsc::error::TryRecvError::Empty)));
    assert_eq!(scenario.event_count(), 0);
    assert_eq!(scenario.stream_epoch(), Some(1));
}
