//! Supervised fail-closed mesh discovery withdrawal custodian (`B5`).

use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use tokio::sync::{mpsc, watch};

use super::Custody;
use super::custody::RunningWithdrawal;
use super::follower::{TaskStop, wait_stopped};
use super::registration::StartupRefusal;
use super::root::start_root;
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::launch::keep_unread;
use crate::remote_adapter::{Mesh, MeshIdentity};

type WithdrawEvent = EventLayer<ShutdownRequested, User<MailAddr, Never>>;

struct MeshFaultWithdrawJob<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    withdraw_rx: mpsc::Receiver<()>,
    stop_rx: watch::Receiver<bool>,
}

impl<Id: MeshIdentity> CustodyRunnable<WithdrawEvent> for MeshFaultWithdrawJob<Id> {
    async fn run(mut self, _control: ControlSender<WithdrawEvent>) {
        let triggered = tokio::select! {
            biased;
            // A trigger and the stop can be ready together: a fault stops the
            // application right after it asks for the withdrawal.
            () = wait_stopped(&mut self.stop_rx) => self.withdraw_rx.try_recv().ok(),
            triggered = self.withdraw_rx.recv() => triggered,
        };
        if triggered.is_some() {
            let _withdrawn = self.mesh.withdraw_discovery().await;
        }
    }
}

struct MeshFaultWithdrawCustodian<Id: MeshIdentity> {
    job: Option<MeshFaultWithdrawJob<Id>>,
    stop: TaskStop,
}

impl<Id: MeshIdentity> BehaviorBase for MeshFaultWithdrawCustodian<Id> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Id: MeshIdentity> Behavior for MeshFaultWithdrawCustodian<Id> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = WithdrawEvent;
    type Sends = InterpreterRequests<CustodyTask<MeshFaultWithdrawJob<Id>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.job.take() {
            Some(job) => Actions::send(InterpreterRequests::one(CustodyTask::new(job))),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            EventLayer::Owned(ShutdownRequested) => {
                self.stop.request();
                Ok(Actions::stop())
            }
            EventLayer::Inner(user) => match user.message {},
        }
    }
}

pub(super) async fn start_fault_withdrawal<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    custody: &mut Custody,
) -> Result<Option<mpsc::Sender<()>>, StartupRefusal> {
    let (withdraw_tx, withdraw_rx) = mpsc::channel(1);
    let (stop, stop_rx) = TaskStop::new();
    let custodian = MeshFaultWithdrawCustodian {
        job: Some(MeshFaultWithdrawJob {
            mesh,
            withdraw_rx,
            stop_rx,
        }),
        stop: stop.clone(),
    };
    let label = "MeshFaultWithdrawCustodian";
    let root = start_root(label, custodian, keep_unread, custody)
        .await
        .map_err(|err| err.of(label))?;
    custody.track_mesh_withdraw(RunningWithdrawal {
        custodian: root.running,
        stop,
    });
    Ok(Some(withdraw_tx))
}
