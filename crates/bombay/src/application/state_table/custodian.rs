//! The custodian that runs one state table's store calls and owns their replies.

use core::future::pending;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use mnesis_store::table::StateTableStore;
use mnesis_store::{Store, StreamKey};
use tokio::sync::{mpsc, watch};
use tokio::task::{Id, JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};

use super::super::Custody;
use super::super::custody::RunningTable;
use super::super::registration::StartupRefusal;
use super::super::root::start_root;
use super::super::task_stop::{TaskStop, wait_stopped};
use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::durable::fault_escalation::StoreFaultMonitor;
use crate::durable::state_table::{
    ExecutedOperation, OpenedTable, PendingReply, StateTableRequest, TableCapacity, TableRoute,
    TableSlots, execute,
};
use crate::durable::{SharedError, StoreFaultEscalation};
use crate::launch::keep_unread;

/// One table about to be served.
pub(in crate::application) struct TableOpening<Backend> {
    pub(in crate::application) label: &'static str,
    pub(in crate::application) store: Store<Backend>,
    pub(in crate::application) table: StreamKey,
    /// The table's effective policy for its own faults.
    pub(in crate::application) policy: StoreFaultEscalation,
    pub(in crate::application) monitor: Arc<StoreFaultMonitor>,
    pub(in crate::application) capacity: TableCapacity,
}

/// The two shares of one served table.
pub(in crate::application) struct ServedTable {
    pub(in crate::application) callers: TableRoute,
    pub(in crate::application) runner: TableRoute,
}

impl<Backend: StateTableStore + 'static> TableOpening<Backend> {
    /// Serve the table until the families have retired.
    pub(in crate::application) async fn serve(
        self,
        custody: &mut Custody,
    ) -> Result<ServedTable, StartupRefusal> {
        let Self {
            label,
            store,
            table,
            policy,
            monitor,
            capacity,
        } = self;
        let OpenedTable {
            callers,
            runner,
            requests,
            slots,
        } = TableRoute::open(table, policy, Arc::clone(&monitor), capacity);
        let (stop, stop_rx) = TaskStop::new();
        let unfinished = Arc::new(OnceLock::new());
        let custodian = StateTableCustodian {
            job: Some(StateTableJob {
                calls: StoreCalls {
                    store,
                    monitor,
                    policy,
                    limit: capacity.total(),
                    running: JoinSet::new(),
                    replies: HashMap::new(),
                    failure: None,
                },
                requests,
                slots,
                stop_rx,
                deadline: custody.tables_deadline(),
                unfinished: Arc::clone(&unfinished),
            }),
            stop: stop.clone(),
        };
        let root = start_root(label, custodian, keep_unread, custody)
            .await
            .map_err(|refusal| refusal.of(label))?;
        custody.track_table(RunningTable {
            custodian: root.running,
            stop,
            unfinished,
        });
        Ok(ServedTable { callers, runner })
    }
}

/// The started store calls of one table and the callers waiting on them.
///
/// The replies stay here rather than in the tasks, so a caller whose task is
/// aborted still learns what is known about its request.
struct StoreCalls<Backend> {
    store: Store<Backend>,
    monitor: Arc<StoreFaultMonitor>,
    policy: StoreFaultEscalation,
    limit: usize,
    running: JoinSet<ExecutedOperation>,
    replies: HashMap<Id, PendingReply>,
    /// Why the custodian retires as failed: the first store call that panicked.
    failure: Option<SharedError>,
}

impl<Backend: StateTableStore + 'static> StoreCalls<Backend> {
    fn has_capacity(&self) -> bool {
        self.running.len() < self.limit
    }

    fn start(&mut self, request: StateTableRequest) {
        let StateTableRequest { operation, reply } = request;
        let call = execute(self.store.clone(), Arc::clone(&self.monitor), operation);
        let task = self.running.spawn(call).id();
        self.replies.insert(task, reply);
    }

    fn settle(&mut self, joined: Result<(Id, ExecutedOperation), JoinError>) {
        let failure = match joined {
            Ok((task, ExecutedOperation { answer, panicked })) => {
                if let Some(reply) = self.replies.remove(&task) {
                    reply.answer(answer);
                }
                panicked
            }
            // `execute` catches a panicking store call, so a lost task means its
            // outcome is unknown.
            Err(lost) => {
                let _reaction = self.monitor.report(self.policy);
                if let Some(reply) = self.replies.remove(&lost.id()) {
                    reply.abandon_started();
                }
                Some(SharedError::new(lost))
            }
        };
        if self.failure.is_none() {
            self.failure = failure;
        }
    }

    /// Answer every started call without waiting for one, and report how many
    /// had not finished.
    fn abandon(&mut self) -> Option<NonZeroUsize> {
        while let Some(joined) = self.running.try_join_next_with_id() {
            self.settle(joined);
        }
        // Not joined: a store call that blocks its thread would hold the join.
        self.running.abort_all();
        let unfinished = NonZeroUsize::new(self.replies.len());
        for (_task, reply) in self.replies.drain() {
            reply.abandon_started();
        }
        unfinished
    }
}

struct StateTableJob<Backend> {
    calls: StoreCalls<Backend>,
    requests: mpsc::Receiver<StateTableRequest>,
    slots: TableSlots,
    stop_rx: watch::Receiver<bool>,
    /// Published once retirement begins.
    deadline: watch::Receiver<Option<Instant>>,
    unfinished: Arc<OnceLock<NonZeroUsize>>,
}

/// Resolve at the published instant. Custody that is gone publishes none, and
/// the drain then ends only when the calls do.
async fn expired(deadline: &mut watch::Receiver<Option<Instant>>) {
    let published = match deadline.wait_for(Option::is_some).await {
        Ok(instant) => *instant,
        Err(_custody_gone) => None,
    };
    match published {
        Some(instant) => sleep_until(instant).await,
        None => pending().await,
    }
}

impl<Backend: StateTableStore + 'static> StateTableJob<Backend> {
    async fn serve(&mut self) {
        loop {
            tokio::select! {
                biased;
                () = wait_stopped(&mut self.stop_rx) => return,
                Some(joined) = self.calls.running.join_next_with_id() => self.calls.settle(joined),
                received = self.requests.recv(), if self.calls.has_capacity() => match received {
                    Some(request) => self.calls.start(request),
                    None => return,
                },
            }
        }
    }

    /// Finish every admitted request, or give up at the deadline.
    async fn drain(&mut self) -> Option<NonZeroUsize> {
        let mut expired = pin!(expired(&mut self.deadline));
        loop {
            tokio::select! {
                biased;
                Some(joined) = self.calls.running.join_next_with_id() => self.calls.settle(joined),
                received = self.requests.recv(), if self.calls.has_capacity() => match received {
                    Some(request) => self.calls.start(request),
                    None => break,
                },
                () = &mut expired => return self.calls.abandon(),
            }
        }
        loop {
            tokio::select! {
                biased;
                joined = self.calls.running.join_next_with_id() => match joined {
                    Some(joined) => self.calls.settle(joined),
                    None => return None,
                },
                () = &mut expired => return self.calls.abandon(),
            }
        }
    }
}

impl<Backend: StateTableStore + 'static> CustodyRunnable<StateTableEvent>
    for StateTableJob<Backend>
{
    async fn run(mut self, control: ControlSender<StateTableEvent>) {
        self.serve().await;
        // Requests admitted before this still run; later ones, and those still
        // waiting for a slot, read `Stopped`.
        self.slots.close();
        self.requests.close();
        if let Some(count) = self.drain().await {
            let _first = self.unfinished.set(count);
        }
        while let Some(request) = self.requests.recv().await {
            request.reply.refuse_unstarted();
        }
        let drained = StateTableDrained {
            failure: self.calls.failure,
        };
        let _custodian_already_retired =
            control.send(EventLayer::Inner(EventLayer::Owned(drained)));
    }
}

struct StateTableDrained {
    failure: Option<SharedError>,
}

type StateTableEvent =
    EventLayer<ShutdownRequested, EventLayer<StateTableDrained, User<MailAddr, Never>>>;

struct StateTableCustodian<Backend> {
    job: Option<StateTableJob<Backend>>,
    stop: TaskStop,
}

impl<Backend> BehaviorBase for StateTableCustodian<Backend> {
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Backend: StateTableStore + 'static> Behavior for StateTableCustodian<Backend> {
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = StateTableEvent;
    type Sends = InterpreterRequests<CustodyTask<StateTableJob<Backend>>>;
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
            EventLayer::Owned(ShutdownRequested) => {
                self.stop.request();
                Ok(Actions::cont())
            }
            EventLayer::Inner(EventLayer::Owned(StateTableDrained { failure })) => match failure {
                Some(cause) => Err(cause),
                None => Ok(Actions::stop()),
            },
            EventLayer::Inner(EventLayer::Inner(user)) => match user.message {},
        }
    }
}
