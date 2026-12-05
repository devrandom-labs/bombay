//! The simulated service accepts owned native store inputs, separately from host lifetime.

use core::num::NonZeroUsize;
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

use crate::Application;
use crate::actors::ActorExt;
use crate::durable::placement::{Holder, Ownership};
use crate::durable::{
    Answer, AssignedKeys, Decision, DurableCall, DurableEntity, DurableProtocol, DurableRequest,
    Mnesis, Resolution, ResultOf, Retry,
};
use crate::ports::transport::Endpoint;
use crate::testing::{
    ClusterSimulator, HostId, HostInput, HostStep, ScenarioEvent, ScenarioInput, SimHost,
};

use super::native::assignment::Authority;
use super::native::inbox::{Cursor, Fault, Observed, Pending};
use super::native::{CHANGE, FIRST, WalletModel, command, entity, namespace, offer};
use super::{Gate, Root};

type Port = Mnesis<Observed, WalletModel, Authority>;
type Response = Answer<DurableRequest, ResultOf<Observed, WalletModel, Authority>>;

#[derive(Clone, Copy)]
struct Wallets;

crate::topology! {
    topology {
        root: Root {}
        hosts { wallets: DurableProtocol<Port>; }
    }
}

enum Command {
    Run(DurableRequest),
    Pump,
}

#[derive(Clone)]
struct Configuration {
    store: Store<Observed>,
    owner: Authority,
}

struct Host {
    runtime: Runtime,
    input: mpsc::Sender<DurableRequest>,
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
        let port = Mnesis::assigned(
            config.store.clone(),
            WalletModel::default(),
            namespace(),
            config.owner.clone(),
            AssignedKeys::Shared,
        );
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(port))
            .with_test_host(identity);
        drop(runtime.spawn(async move {
            let result = app
                .run_with(move |live| async move {
                    let wallet = live.entities(Wallets).entity("wallet".to_owned());
                    while let Some(request) = requests.recv().await {
                        let response = wallet
                            .call(&live, |reply| DurableCall::new(request, reply))
                            .await
                            .expect("native simulator call");
                        assert!(answers.try_send(response).is_ok(), "one answer per turn");
                    }
                })
                .await;
            assert!(
                result.is_ok(),
                "the selected host runs its native application"
            );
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

struct Scenario {
    hosts: ClusterSimulator<Host>,
    raw: Store<InMemoryStore>,
    before: Arc<Gate>,
    service: mpsc::Receiver<Pending>,
    controller: Runtime,
    stream: StreamKey,
    owner: Authority,
    endpoint: Option<Endpoint>,
}

impl Scenario {
    fn boot() -> Self {
        let raw = InMemoryStore::new().into_store();
        let before = Gate::closed();
        let mut observed = Observed::new(raw.clone());
        observed.before_submit = Some(Arc::clone(&before));
        let (submit, service) = mpsc::channel(1);
        observed.gate = Some(submit);
        let store = Store::new(observed);
        let controller = Builder::new_current_thread()
            .build()
            .expect("service controller");
        let namespace = namespace();
        let id = entity("wallet");
        let stream = namespace.stream(&id);
        let administration = Mnesis::scoped_local(store.clone(), WalletModel::default(), namespace);
        let _revision = controller
            .block_on(administration.advance(&id, FIRST, None))
            .expect("persist policy");
        let owner = Authority::new("wallet", "controller", Ownership::Unassigned).live();
        let config = Configuration {
            store,
            owner: owner.clone(),
        };
        let hosts = ClusterSimulator::new(vec![config], NonZeroUsize::MIN).expect("one host");
        let mut scenario = Self {
            hosts,
            raw,
            before,
            service,
            controller,
            stream,
            owner,
            endpoint: None,
        };
        scenario.start();
        scenario
    }

    fn turn(&mut self, input: Command) -> Vec<Response> {
        self.hosts
            .advance(ScenarioInput::Local { host: HOST, input })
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
        let started = self
            .hosts
            .advance(ScenarioInput::Start(HOST))
            .expect("fresh session boots");
        let [ScenarioEvent::Started { endpoint, .. }] = started.as_slice() else {
            panic!("the simulator identifies the exact boot endpoint");
        };
        if let Some(previous) = self.endpoint.replace(endpoint.clone()) {
            assert_eq!(previous.node(), endpoint.node());
            assert_ne!(previous.session(), endpoint.session());
        }
    }

    fn assert_installed_boot(&self) {
        let endpoint = self.endpoint.as_ref().expect("simulated boot");
        let installed = self
            .owner
            .installed_holder()
            .expect("confirmed simulator writer");
        assert_eq!(&installed.node, endpoint.node());
        assert_eq!(&installed.runtime, endpoint.session());
    }

    fn execute(&mut self, discriminator: u128) {
        let replies = self.turn(Command::Run(DurableRequest::Execute {
            offer: offer(FIRST, discriminator, CHANGE),
            retry: Retry::Once,
        }));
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

    fn transfer(&mut self) -> core::num::NonZeroU64 {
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

    fn recover(&mut self) -> ResultOf<Observed, WalletModel, Authority> {
        let answers = self.turn(Command::Run(DurableRequest::Recover(command(CHANGE))));
        let Ok([Answer::Outcome(answer)]) = <[Response; 1]>::try_from(answers) else {
            panic!("cold recovery returns one original observation");
        };
        answer
    }
}

fn original(
    recovered: ResultOf<Observed, WalletModel, Authority>,
    receipt: CommandReceipt<Cursor>,
) {
    let Resolution::Recovered(answer) = recovered.result else {
        panic!("recovered original receipt")
    };
    assert_eq!(answer.receipt, receipt);
    assert_eq!(receipt.version, Some(Version::INITIAL));
    assert_eq!(receipt.position, Some(Cursor::at(InMemoryAllPos::INITIAL)));
    assert!(matches!(answer.decision, Decision::Changed(reply) if reply.get() == 19));
    assert_eq!(recovered.offer.original(), CHANGE);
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
    assert!(matches!(scenario.recover().result, Resolution::Missing));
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
    original(scenario.recover(), receipt);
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
    assert!(matches!(scenario.recover().result, Resolution::Missing));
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
        answer.result,
        Resolution::Uncertain(AppendError::Store(Fault::Lost(_)))
    ));
    scenario.crash();
    scenario.start();
    original(scenario.recover(), receipt);
    assert_eq!(scenario.event_count(), 1);
}
