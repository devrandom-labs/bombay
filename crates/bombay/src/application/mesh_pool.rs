//! The task that owns an application's mesh: it sends the outbound calls, holds the declared
//! routes, and withdraws and closes everything when the application retires.

use std::sync::Arc;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use tokio::sync::{mpsc, oneshot, watch};

use super::Custody;
use super::custody::{RunningActor, ShutdownRequest, retire_custodian};
use super::identity::{MESH_LABEL, MeshClosure};
use super::registration::StartupRefusal;
use super::root::start_root;
use super::task_stop::{TaskStop, wait_stopped};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::launch::keep_unread;
#[cfg(feature = "axum")]
use crate::remote_adapter::NetworkLayoutKind;
use crate::remote_adapter::{
    Exposure, Mesh, MeshCloseError, MeshIdentity, OutboundMesh, OutboundMeshPool, PlacedSessionEnd,
};

/// Directives that wait while the custodian runs one.
const DIRECTIVES: usize = 4;

type MeshEvent = EventLayer<ShutdownRequested, User<MailAddr, Never>>;

/// The routes an application declared, and what already failed while withdrawing them.
#[derive(Default)]
pub(crate) struct HeldRoutes {
    pub(crate) exposures: Vec<Exposure>,
    /// A teardown failure from an earlier withdrawal, reported when the mesh closes.
    pub(crate) failure: Option<MeshCloseError>,
}

impl HeldRoutes {
    pub(crate) fn record(&mut self, outcome: Result<(), MeshCloseError>) {
        if let Err(error) = outcome {
            MeshCloseError::combine(&mut self.failure, error);
        }
    }

    /// Withdraw discovery, then every declared route newest first, each draining its
    /// in-flight calls before the next.
    pub(crate) async fn withdraw<Id: MeshIdentity>(&mut self, mesh: &Mesh<Id>) {
        self.record(mesh.withdraw_discovery().await);
        while let Some(exposure) = self.exposures.pop() {
            self.record(exposure.withdraw().await);
        }
    }
}

enum MeshDirective {
    /// Own the routes that were just declared.
    Hold(HeldRoutes),
    /// Stop serving peers, and answer the calls already admitted.
    Withdraw(oneshot::Sender<()>),
    /// Withdraw, then close the session.
    Close(oneshot::Sender<Result<(), MeshCloseError>>),
}

/// Whether peers can call an actor of this application.
#[cfg(feature = "axum")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActorExposure {
    None,
    Exposed,
}

/// Requests the custodian's shutdown when the application is gone, also without `shutdown`.
///
/// The request ends the placement session `Closed` before it returns. The custodian learns of
/// the drop only later, and serve tasks and remote references may hold the mesh for longer, so
/// neither may still acquire a grant for an application that no longer exists.
struct PlacementFence(ShutdownRequest);

impl Drop for PlacementFence {
    fn drop(&mut self) {
        // A custodian that has ended refuses the request, and its session is over.
        let _requested_or_ended = (self.0)();
    }
}

/// An application's hold on its running mesh.
pub(crate) struct MeshLease {
    outbound: OutboundMesh,
    directives: mpsc::Sender<MeshDirective>,
    custodian: RunningActor,
    _fence: PlacementFence,
    stop: TaskStop,
    locators: Vec<String>,
    #[cfg(feature = "axum")]
    layout: NetworkLayoutKind,
    #[cfg(feature = "axum")]
    exposure: ActorExposure,
}

impl MeshLease {
    /// Hand `mesh` and its `pool` to a custodian of their own.
    pub(super) async fn start<Id: MeshIdentity>(
        mesh: Arc<Mesh<Id>>,
        outbound: OutboundMesh,
        pool: OutboundMeshPool<Id>,
        custody: &mut Custody,
    ) -> Result<Self, StartupRefusal> {
        let (directives, received) = mpsc::channel(DIRECTIVES);
        let (stop, stopped) = TaskStop::new();
        #[cfg(feature = "durable")]
        let (fault, faults) = mpsc::channel(1);
        let locators = mesh.bound_locators();
        #[cfg(feature = "axum")]
        let layout = mesh.identity().network().layout.kind();
        let placed = Arc::downgrade(&mesh);
        let custodian = MeshCustodian {
            job: Some(MeshJob {
                node: MeshNode {
                    mesh,
                    routes: HeldRoutes::default(),
                },
                pool,
                directives: received,
                #[cfg(feature = "durable")]
                faults,
                stopped,
            }),
            stop: stop.clone(),
        };
        let root = start_root(MESH_LABEL, custodian, keep_unread, custody)
            .await
            .map_err(|refused| refused.of(MESH_LABEL))?;
        #[cfg(feature = "durable")]
        {
            custody.mesh_withdraw_tx = Some(fault);
        }
        let mut custodian = root.running;
        let request = Arc::clone(&custodian.request_shutdown);
        custodian.request_shutdown = Arc::new(move || {
            if let Some(mesh) = placed.upgrade() {
                mesh.end_placed_session(PlacedSessionEnd::Closed);
            }
            request()
        });
        Ok(Self {
            outbound,
            directives,
            _fence: PlacementFence(Arc::clone(&custodian.request_shutdown)),
            custodian,
            stop,
            locators,
            #[cfg(feature = "axum")]
            layout,
            #[cfg(feature = "axum")]
            exposure: ActorExposure::None,
        })
    }

    pub(super) const fn outbound(&self) -> &OutboundMesh {
        &self.outbound
    }

    /// The addresses this node listens on, each with the port the system assigned.
    pub(super) fn locators(&self) -> &[String] {
        &self.locators
    }

    #[cfg(feature = "axum")]
    pub(super) const fn layout(&self) -> NetworkLayoutKind {
        self.layout
    }

    #[cfg(feature = "axum")]
    pub(super) const fn exposes_actors(&self) -> bool {
        matches!(self.exposure, ActorExposure::Exposed)
    }

    /// Hand the declared `routes` over, or give them back when the custodian has ended.
    pub(super) async fn hold(&mut self, routes: HeldRoutes) -> Result<(), HeldRoutes> {
        #[cfg(feature = "axum")]
        if !routes.exposures.is_empty() {
            self.exposure = ActorExposure::Exposed;
        }
        match self.directives.send(MeshDirective::Hold(routes)).await {
            Ok(()) => Ok(()),
            Err(mpsc::error::SendError(MeshDirective::Hold(routes))) => Err(routes),
            // Only what was sent comes back.
            Err(mpsc::error::SendError(MeshDirective::Withdraw(_) | MeshDirective::Close(_))) => {
                Ok(())
            }
        }
    }

    /// Stop serving peers. Calls of this application still reach them.
    pub(crate) async fn withdraw(&self) {
        let (done, withdrawn) = oneshot::channel();
        if self
            .directives
            .send(MeshDirective::Withdraw(done))
            .await
            .is_ok()
        {
            // A custodian that ends meanwhile is reported by `close`.
            let _withdrawn_or_ended = withdrawn.await;
        }
    }

    /// Close the session, then end and join the custodian.
    pub(crate) async fn close(self) -> MeshClosure {
        let (done, closing) = oneshot::channel();
        let closed = if self
            .directives
            .send(MeshDirective::Close(done))
            .await
            .is_ok()
        {
            closing.await.unwrap_or(Err(MeshCloseError::Abandoned))
        } else {
            Err(MeshCloseError::Abandoned)
        };
        self.stop.request();
        MeshClosure {
            closed,
            custodian: retire_custodian(self.custodian).await,
        }
    }

    /// Cut the session without waiting for the withdrawal that is still running, and join
    /// the custodian. Dropping the lease cuts it as well.
    pub(crate) async fn cut(self) -> MeshClosure {
        self.stop.request();
        MeshClosure {
            closed: Ok(()),
            custodian: retire_custodian(self.custodian).await,
        }
    }
}

/// The mesh and the routes on it.
pub(super) struct MeshNode<Id: MeshIdentity> {
    pub(super) mesh: Arc<Mesh<Id>>,
    pub(super) routes: HeldRoutes,
}

impl<Id: MeshIdentity> MeshNode<Id> {
    async fn withdraw(&mut self) {
        // Fence new acquisitions before the unbounded discovery withdrawal and route drain.
        self.mesh.end_placed_session(PlacedSessionEnd::Closed);
        self.routes.withdraw(&self.mesh).await;
        self.routes.record(self.mesh.close_job_exposures().await);
    }

    pub(super) async fn close(&mut self) -> Result<(), MeshCloseError> {
        self.withdraw().await;
        self.routes.record(self.mesh.close().await);
        self.routes.failure.take().map_or(Ok(()), Err)
    }

    async fn follow(&mut self, directive: MeshDirective) {
        match directive {
            MeshDirective::Hold(routes) => self.routes = routes,
            MeshDirective::Withdraw(done) => {
                self.withdraw().await;
                // Nobody waits any more when the shutdown was dropped.
                let _unheard = done.send(());
            }
            MeshDirective::Close(done) => {
                let _unheard = done.send(self.close().await);
            }
        }
    }
}

/// Ends the placement session `Closed` when the custodian's task is dropped, for example with
/// its runtime.
impl<Id: MeshIdentity> Drop for MeshNode<Id> {
    fn drop(&mut self) {
        self.mesh.end_placed_session(PlacedSessionEnd::Closed);
    }
}

struct MeshJob<Id: MeshIdentity> {
    node: MeshNode<Id>,
    pool: OutboundMeshPool<Id>,
    directives: mpsc::Receiver<MeshDirective>,
    /// Asks for the withdrawal of discovery when a store fault stops the application.
    #[cfg(feature = "durable")]
    faults: mpsc::Receiver<()>,
    stopped: watch::Receiver<bool>,
}

impl<Id: MeshIdentity> CustodyRunnable<MeshEvent> for MeshJob<Id> {
    async fn run(self, _control: ControlSender<MeshEvent>) {
        let Self {
            mut node,
            pool,
            mut directives,
            #[cfg(feature = "durable")]
            mut faults,
            mut stopped,
        } = self;
        let mut pool_stopped = stopped.clone();
        // The calls of a retiring actor go on while the routes drain.
        let calls = pool.serve_until(async move { wait_stopped(&mut pool_stopped).await });
        let steering = async move {
            loop {
                #[cfg(feature = "durable")]
                let faulted = faults.recv();
                #[cfg(not(feature = "durable"))]
                let faulted = core::future::ready(None::<()>);
                tokio::select! {
                    biased;
                    Some(directive) = directives.recv() => tokio::select! {
                        biased;
                        () = node.follow(directive) => {}
                        () = wait_stopped(&mut stopped) => {
                            // Nobody waits for the calls still being answered any more.
                            node.mesh.cut().await;
                            break;
                        }
                    },
                    Some(()) = faulted => {
                        let withdrawn = node.mesh.withdraw_discovery().await;
                        node.routes.record(withdrawn);
                    }
                    () = wait_stopped(&mut stopped) => break,
                }
            }
        };
        tokio::join!(calls, steering);
    }
}

struct MeshCustodian<Id: MeshIdentity> {
    job: Option<MeshJob<Id>>,
    stop: TaskStop,
}

impl<Id: MeshIdentity> BehaviorBase for MeshCustodian<Id> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Id: MeshIdentity> Behavior for MeshCustodian<Id> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = MeshEvent;
    type Sends = InterpreterRequests<CustodyTask<MeshJob<Id>>>;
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

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../tests/application_remote_whitebox/close_conservation.rs"]
mod close_conservation_tests;
