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
use super::registration::{StartupRefusal, start_root};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::launch::keep_unread;
use crate::remote_adapter::{Mesh, MeshIdentity};

type WithdrawEvent = EventLayer<ShutdownRequested, User<MailAddr, Never>>;

struct MeshFaultWithdrawJob<Id: MeshIdentity> {
    mesh: Arc<Mesh<Id>>,
    withdraw_rx: mpsc::UnboundedReceiver<()>,
    stop_rx: watch::Receiver<bool>,
}

impl<Id: MeshIdentity> CustodyRunnable<WithdrawEvent> for MeshFaultWithdrawJob<Id> {
    async fn run(mut self, _control: ControlSender<WithdrawEvent>) {
        let mut stop_rx = self.stop_rx;
        tokio::select! {
            biased;
            () = async {
                while !*stop_rx.borrow_and_update() {
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
            } => {}
            triggered = self.withdraw_rx.recv() => {
                if triggered.is_some() {
                    let _withdrawn = self.mesh.withdraw_discovery().await;
                }
            }
        }
    }
}

struct MeshFaultWithdrawCustodian<Id: MeshIdentity> {
    job: Option<MeshFaultWithdrawJob<Id>>,
    stop_tx: watch::Sender<bool>,
}

impl<Id: MeshIdentity> Drop for MeshFaultWithdrawCustodian<Id> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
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
                self.stop_tx.send_replace(true);
                Ok(Actions::stop())
            }
            EventLayer::Inner(user) => match user.message {},
        }
    }
}

pub(super) async fn start_fault_withdrawal<Id: MeshIdentity>(
    mesh: Arc<Mesh<Id>>,
    custody: &mut Custody,
) -> Result<Option<mpsc::UnboundedSender<()>>, StartupRefusal> {
    let (withdraw_tx, withdraw_rx) = mpsc::unbounded_channel();
    let (stop_tx, stop_rx) = watch::channel(false);
    let custodian = MeshFaultWithdrawCustodian {
        job: Some(MeshFaultWithdrawJob {
            mesh,
            withdraw_rx,
            stop_rx,
        }),
        stop_tx,
    };
    let label = "MeshFaultWithdrawCustodian";
    let root = start_root(label, custodian, Box::new(keep_unread), custody)
        .await
        .map_err(|err| err.of(label))?;
    custody.track_internal_post_family(root.running);
    Ok(Some(withdraw_tx))
}
