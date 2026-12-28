//! The one custodian every log follower of an application runs under.

use core::future::Future;
use std::sync::{Arc, OnceLock};

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use tokio::sync::watch;

use super::Custody;
use super::custody::RunningFollower;
use super::registration::StartupRefusal;
use super::root::start_root;
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::projection::worker::{FailureOrigin, FollowEnd, ProjectionFailure};
use crate::durable::{SharedError, StoreFaultEscalation};
use crate::launch::keep_unread;
use crate::terminal::FollowerEndKind;

/// Stops the task of one internal custodian.
///
/// The custodian holds one and the application's custody holds another; the
/// first of them to go stops the task. Custody needs its own: an application
/// dropped without shutdown cancels the custodian, which then joins its task
/// before it goes itself.
#[derive(Clone)]
pub(super) struct TaskStop(watch::Sender<bool>);

impl TaskStop {
    pub(super) fn new() -> (Self, watch::Receiver<bool>) {
        let (stop, stopped) = watch::channel(false);
        (Self(stop), stopped)
    }

    pub(super) fn request(&self) {
        self.0.send_replace(true);
    }
}

impl Drop for TaskStop {
    fn drop(&mut self) {
        self.request();
    }
}

/// Resolve once a [`TaskStop`] was requested.
pub(super) async fn wait_stopped(stop_rx: &mut watch::Receiver<bool>) {
    // An error means every `TaskStop` is gone, which requested the stop as well.
    let _stopped_or_gone = stop_rx.wait_for(|stopped| *stopped).await;
}

/// Why a log follower ended.
#[derive(Debug)]
pub(super) enum FollowerEnd {
    /// Shutdown asked it to stop.
    StopRequested,
    /// Another process advanced its checkpoint; this one is no longer the owner.
    Superseded,
    /// Storage failed.
    StoreFault(SharedError),
    /// The read side returned an error: a projector, a sink, a saga codec or a
    /// queue source. The follower stops and nothing reads the cause.
    ReadSide,
    /// The read side refuses for good what this process cannot change, so shutdown is
    /// unclean.
    Unusable(SharedError),
    /// The read side panicked.
    Panicked(SharedError),
}

impl FollowerEnd {
    const fn kind(&self) -> FollowerEndKind {
        match self {
            Self::StopRequested => FollowerEndKind::StopRequested,
            Self::Superseded => FollowerEndKind::Superseded,
            Self::StoreFault(_) => FollowerEndKind::StoreFault,
            Self::ReadSide | Self::Unusable(_) => FollowerEndKind::ReadSide,
            Self::Panicked(_) => FollowerEndKind::Panicked,
        }
    }
}

/// How the three projection workers report their end.
impl From<Result<FollowEnd, ProjectionFailure>> for FollowerEnd {
    fn from(outcome: Result<FollowEnd, ProjectionFailure>) -> Self {
        match outcome {
            // A worker told to follow until the stop request never ends at the
            // live tail.
            Ok(FollowEnd::StopRequested | FollowEnd::ReachedLiveTail) => Self::StopRequested,
            Err(ProjectionFailure { origin, cause }) => match origin {
                FailureOrigin::Store => Self::StoreFault(cause),
                FailureOrigin::ReadSideError => Self::ReadSide,
                FailureOrigin::ReadSidePanic => Self::Panicked(cause),
            },
        }
    }
}

/// Where a custodian writes why its follower ended, before it stops, and
/// custody reads it, after the join.
pub(super) type FollowerEndSlot = Arc<OnceLock<FollowerEndKind>>;

/// When retirement asks a follower to stop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum StopTurn {
    /// At once, so that no follower's drain uses up the window of another.
    Together,
    /// Once every follower started after it has retired: one of them needs it to finish.
    AfterLater,
}

/// A worker that follows the log of one store until it is told to stop.
pub(super) trait LogFollower: Send + 'static {
    const STOP_TURN: StopTurn = StopTurn::Together;

    /// Follow the log until `stopped` resolves or following fails.
    fn follow_until(
        self,
        stopped: impl Future<Output = ()> + Send,
    ) -> impl Future<Output = FollowerEnd> + Send;
}

/// Where a follower reports a failed store, and under which policy.
pub(super) struct FaultReporting {
    pub(super) monitor: Arc<StoreFaultMonitor>,
    pub(super) policy: StoreFaultEscalation,
}

type FollowerEvent = EventLayer<ShutdownRequested, EventLayer<FollowerEnd, User<MailAddr, Never>>>;

struct FollowerJob<Follower> {
    follower: Follower,
    faults: FaultReporting,
    stop_rx: watch::Receiver<bool>,
}

impl<Follower: LogFollower> CustodyRunnable<FollowerEvent> for FollowerJob<Follower> {
    async fn run(self, control: ControlSender<FollowerEvent>) {
        let Self {
            follower,
            faults,
            mut stop_rx,
        } = self;
        let end = follower.follow_until(wait_stopped(&mut stop_rx)).await;
        if let FollowerEnd::StoreFault(_) = &end {
            // The end already names the fault; whether the policy also stops
            // the application changes nothing for this follower.
            let _reaction = faults.monitor.report(faults.policy);
        }
        let _custodian_already_retired = control.send(EventLayer::Inner(EventLayer::Owned(end)));
    }
}

/// Owns one live follower and joins its final checkpoint before retiring.
struct FollowerCustodian<Follower> {
    job: Option<FollowerJob<Follower>>,
    stop: TaskStop,
    end: FollowerEndSlot,
}

impl<Follower> BehaviorBase for FollowerCustodian<Follower> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Follower: LogFollower> Behavior for FollowerCustodian<Follower> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = FollowerEvent;
    type Sends = InterpreterRequests<CustodyTask<FollowerJob<Follower>>>;
    type Ph = Never;
    type Error = SharedError;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(match self.job.take() {
            Some(job) => Actions::send(InterpreterRequests::one(CustodyTask::new(job))),
            None => Actions::cont(),
        })
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        match event {
            // Retire only once the job reports its end, so a failed final
            // checkpoint is not lost.
            EventLayer::Owned(ShutdownRequested) => {
                self.stop.request();
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(end)) => {
                // The job reports once, so the slot is still empty.
                let _first = self.end.set(end.kind());
                match end {
                    FollowerEnd::StoreFault(cause)
                    | FollowerEnd::Unusable(cause)
                    | FollowerEnd::Panicked(cause) => Err(cause),
                    FollowerEnd::StopRequested
                    | FollowerEnd::Superseded
                    | FollowerEnd::ReadSide => Ok(Actions::stop()),
                }
            }
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
        }
    }
}

/// Hand `follower` to a custodian that retires before the entity families.
pub(super) async fn start_follower<Follower: LogFollower>(
    label: &'static str,
    follower: Follower,
    faults: FaultReporting,
    custody: &mut Custody,
) -> Result<(), StartupRefusal> {
    let (stop, stop_rx) = TaskStop::new();
    let end = FollowerEndSlot::default();
    let custodian = FollowerCustodian {
        job: Some(FollowerJob {
            follower,
            faults,
            stop_rx,
        }),
        stop: stop.clone(),
        end: Arc::clone(&end),
    };
    let root = start_root(label, custodian, keep_unread, custody)
        .await
        .map_err(|refusal| refusal.of(label))?;
    custody.track_follower(RunningFollower {
        custodian: root.running,
        stop,
        stop_turn: Follower::STOP_TURN,
        end,
    });
    Ok(())
}
