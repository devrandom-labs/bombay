//! Supervised coordinator actor for Orleans/OTP [`VirtualActors`](super::VirtualActors) (`B15`).

use core::hash::Hash;
use core::time::Duration;
use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient, EventLayer,
    InitializationTurn, InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use timers::TimerQueue;
use tokio::sync::watch;

use super::{VirtualActorFactory, VirtualActorPolicy, VirtualActorRecovery};
use crate::address::MailAddr;
use crate::application::actor::{BehaviorOf, LocalCallError, ProtocolOf, RegisteredActor};
use crate::application::keyed_admission::{KeyReplyTracker, elapsed_nanos_since};
use crate::application::registration::start_root_with_host;
use crate::application::root::{LaunchOn, Outermost, RootHost, ShutdownLane};
use crate::application::{JoinAfter, ShutdownRequest, actor_name};
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::local::reply::Reply;
use crate::topology::AppSpaces;

pub(super) struct ResolvedTarget<P: Protocol<Addr = MailAddr>> {
    pub(super) activation_id: u64,
    pub(super) recipient: EstablishedRecipient<P>,
    pub(super) tracker: Arc<KeyReplyTracker>,
}

impl<P: Protocol<Addr = MailAddr>> Clone for ResolvedTarget<P> {
    fn clone(&self) -> Self {
        Self {
            activation_id: self.activation_id,
            recipient: self.recipient.clone(),
            tracker: Arc::clone(&self.tracker),
        }
    }
}

pub(super) enum CoordinatorCommand<Key, P: Protocol<Addr = MailAddr>> {
    Acquire {
        key: Key,
        failed_activation: Option<u64>,
        reply: Reply<Result<ResolvedTarget<P>, LocalCallError>>,
    },
    Passivate {
        key: Key,
        reply: Reply<bool>,
    },
    ActiveCount {
        reply: Reply<usize>,
    },
}

pub(super) enum CoordinatorInternal<Key, P: Protocol<Addr = MailAddr>> {
    Activated {
        key: Key,
        activation_id: u64,
        recipient: EstablishedRecipient<P>,
        request_shutdown: ShutdownRequest,
    },
    ActivationFailed {
        key: Key,
        activation_id: u64,
    },
    Retired {
        key: Key,
        activation_id: u64,
        crashed: bool,
    },
    IdleTick {
        generation: u64,
    },
}

pub(super) type CoordinatorEvent<Key, P> = EventLayer<
    ShutdownRequested,
    EventLayer<CoordinatorInternal<Key, P>, User<MailAddr, CoordinatorCommand<Key, P>>>,
>;

pub(super) enum VirtualCoordinatorJob<Actor: RegisteredActor, Key> {
    Activate {
        key: Key,
        activation_id: u64,
        actor: Actor,
        host: RootHost,
        stop_rx: watch::Receiver<bool>,
    },
    IdleTick {
        deadline: Instant,
        generation: u64,
        stop_rx: watch::Receiver<bool>,
    },
}

async fn wait_stopped(stop_rx: &mut watch::Receiver<bool>) {
    while !*stop_rx.borrow_and_update() {
        if stop_rx.changed().await.is_err() {
            break;
        }
    }
}

impl<Actor, Key> CustodyRunnable<CoordinatorEvent<Key, ProtocolOf<Actor>>>
    for VirtualCoordinatorJob<Actor, Key>
where
    Actor: RegisteredActor,
    BehaviorOf<Actor>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
{
    async fn run(self, control: ControlSender<CoordinatorEvent<Key, ProtocolOf<Actor>>>) {
        match self {
            Self::IdleTick {
                deadline,
                generation,
                mut stop_rx,
            } => {
                tokio::select! {
                    biased;
                    () = wait_stopped(&mut stop_rx) => {}
                    () = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                        let _closed = control.send(EventLayer::Inner(EventLayer::Owned(
                            CoordinatorInternal::IdleTick { generation },
                        )));
                    }
                }
            }
            Self::Activate {
                key,
                activation_id,
                actor,
                host,
                mut stop_rx,
            } => {
                let name = actor_name::<Actor>();
                let started = start_root_with_host::<BehaviorOf<Actor>, AppSpaces, Outermost>(
                    name,
                    actor.into_behavior(),
                    Arc::clone(&host.spaces),
                    Box::new(Actor::settle_unread),
                    &host,
                )
                .await;
                let root = match started {
                    Ok(root) => root,
                    Err(_) => {
                        let _closed = control.send(EventLayer::Inner(EventLayer::Owned(
                            CoordinatorInternal::ActivationFailed { key, activation_id },
                        )));
                        return;
                    }
                };
                let recipient = root.endpoint.established_recipient();
                let request_shutdown = Arc::clone(&root.running.request_shutdown);
                let _closed = control.send(EventLayer::Inner(EventLayer::Owned(
                    CoordinatorInternal::Activated {
                        key: key.clone(),
                        activation_id,
                        recipient,
                        request_shutdown: Arc::clone(&request_shutdown),
                    },
                )));

                let termination = root.running.termination.clone();
                tokio::select! {
                    biased;
                    _terminated = termination => {}
                    () = wait_stopped(&mut stop_rx) => {
                        let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                    }
                }
                let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                let joined = (root.running.join)(JoinAfter::ShutdownRequest).await;
                let crashed = matches!(root.running.termination.try_get(), Some(Err(_)))
                    || joined.joined.is_err()
                    || matches!(joined.joined, Ok(Err(_)));
                let _closed = control.send(EventLayer::Inner(EventLayer::Owned(
                    CoordinatorInternal::Retired {
                        key,
                        activation_id,
                        crashed,
                    },
                )));
            }
        }
    }
}

enum KeySlot<P: Protocol<Addr = MailAddr>> {
    Activating {
        activation_id: u64,
        waiters: Vec<Reply<Result<ResolvedTarget<P>, LocalCallError>>>,
    },
    Active {
        activation_id: u64,
        recipient: EstablishedRecipient<P>,
        request_shutdown: ShutdownRequest,
        tracker: Arc<KeyReplyTracker>,
        idle_generation: u64,
    },
    Retiring {
        activation_id: u64,
        waiters: Vec<Reply<Result<ResolvedTarget<P>, LocalCallError>>>,
        passivating: bool,
    },
    Exhausted,
}

pub(super) struct VirtualActorCoordinator<Actor: RegisteredActor, Key, Factory> {
    policy: VirtualActorPolicy,
    factory: Arc<Factory>,
    host: RootHost,
    epoch: Instant,
    entries: HashMap<Key, KeySlot<ProtocolOf<Actor>>>,
    crash_history: HashMap<Key, VecDeque<Instant>>,
    idle_queue: TimerQueue<Instant, Key, u64>,
    next_activation_id: u64,
    next_idle_gen: u64,
    armed_tick_gen: u64,
    armed_deadline: Option<Instant>,
    stopping: bool,
    stop_tx: watch::Sender<bool>,
}

impl<Actor, Key, Factory> VirtualActorCoordinator<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    BehaviorOf<Actor>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
{
    pub(super) fn new(policy: VirtualActorPolicy, factory: Factory, host: RootHost) -> Self {
        let (stop_tx, _rx) = watch::channel(false);
        Self {
            policy,
            factory: Arc::new(factory),
            host,
            epoch: Instant::now(),
            entries: HashMap::new(),
            crash_history: HashMap::new(),
            idle_queue: TimerQueue::new(),
            next_activation_id: 0,
            next_idle_gen: 0,
            armed_tick_gen: 0,
            armed_deadline: None,
            stopping: false,
            stop_tx,
        }
    }

    fn active_or_in_flight_count(&self) -> usize {
        self.entries
            .values()
            .filter(|slot| !matches!(slot, KeySlot::Exhausted))
            .count()
    }

    fn maybe_arm_idle_tick(&mut self) -> Option<CustodyTask<VirtualCoordinatorJob<Actor, Key>>> {
        let next = self.idle_queue.next_deadline()?;
        if self.armed_deadline.is_some_and(|armed| armed <= next) {
            return None;
        }
        self.armed_tick_gen = self.armed_tick_gen.saturating_add(1);
        self.armed_deadline = Some(next);
        Some(CustodyTask::new(VirtualCoordinatorJob::IdleTick {
            deadline: next,
            generation: self.armed_tick_gen,
            stop_rx: self.stop_tx.subscribe(),
        }))
    }

    fn schedule_idle_check(&mut self, key: Key, delay: Duration) -> u64 {
        self.next_idle_gen = self.next_idle_gen.saturating_add(1);
        let generation = self.next_idle_gen;
        if let Some(deadline) = Instant::now().checked_add(delay) {
            let _scheduled = self.idle_queue.schedule(key, deadline, generation);
        }
        generation
    }

    fn record_crash_allows_restart(&mut self, key: &Key, now: Instant) -> bool {
        match self.policy.recovery_policy() {
            VirtualActorRecovery::NoRestart => false,
            VirtualActorRecovery::OneForOne {
                max_restarts,
                window,
            } => {
                if max_restarts == 0 {
                    return false;
                }
                let history = self.crash_history.entry(key.clone()).or_default();
                while let Some(&oldest) = history.front() {
                    if now.saturating_duration_since(oldest) > window {
                        history.pop_front();
                    } else {
                        break;
                    }
                }
                if history.len() >= max_restarts as usize {
                    false
                } else {
                    history.push_back(now);
                    true
                }
            }
        }
    }

    fn spawn_activation(
        &mut self,
        key: Key,
        waiters: Vec<Reply<Result<ResolvedTarget<ProtocolOf<Actor>>, LocalCallError>>>,
    ) -> Option<CustodyTask<VirtualCoordinatorJob<Actor, Key>>> {
        if self.active_or_in_flight_count() >= self.policy.entry_capacity().get() {
            for waiter in waiters {
                waiter.respond(Err(LocalCallError::Closed)).publish();
            }
            return None;
        }
        self.next_activation_id = self.next_activation_id.saturating_add(1);
        let activation_id = self.next_activation_id;
        let actor = self.factory.create(&key);
        let job = VirtualCoordinatorJob::Activate {
            key: key.clone(),
            activation_id,
            actor,
            host: self.host.clone(),
            stop_rx: self.stop_tx.subscribe(),
        };
        self.entries.insert(
            key,
            KeySlot::Activating {
                activation_id,
                waiters,
            },
        );
        Some(CustodyTask::new(job))
    }

    fn handle_acquire(
        &mut self,
        key: Key,
        failed_activation: Option<u64>,
        reply: Reply<Result<ResolvedTarget<ProtocolOf<Actor>>, LocalCallError>>,
    ) -> Option<CustodyTask<VirtualCoordinatorJob<Actor, Key>>> {
        if self.stopping {
            reply.respond(Err(LocalCallError::Closed)).publish();
            return None;
        }
        match self.entries.get_mut(&key) {
            Some(KeySlot::Active {
                activation_id,
                recipient,
                request_shutdown,
                tracker,
                idle_generation,
            }) => {
                if failed_activation == Some(*activation_id) {
                    let act_id = *activation_id;
                    let shutdown = Arc::clone(request_shutdown);
                    let _ignored = catch_unwind(AssertUnwindSafe(|| (shutdown)()));
                    self.entries.insert(
                        key,
                        KeySlot::Retiring {
                            activation_id: act_id,
                            waiters: vec![reply],
                            passivating: false,
                        },
                    );
                    return None;
                }
                let resolved = ResolvedTarget {
                    activation_id: *activation_id,
                    recipient: recipient.clone(),
                    tracker: Arc::clone(tracker),
                };
                if let Some(idle_after) = self.policy.idle_timeout() {
                    let next_gen = self.next_idle_gen.saturating_add(1);
                    self.next_idle_gen = next_gen;
                    *idle_generation = next_gen;
                    if let Some(deadline) = Instant::now().checked_add(idle_after) {
                        let _scheduled = self.idle_queue.schedule(key, deadline, next_gen);
                    }
                }
                reply.respond(Ok(resolved)).publish();
                None
            }
            Some(KeySlot::Activating { waiters, .. } | KeySlot::Retiring { waiters, .. }) => {
                waiters.push(reply);
                None
            }
            Some(KeySlot::Exhausted) => {
                reply.respond(Err(LocalCallError::Closed)).publish();
                None
            }
            None => self.spawn_activation(key, vec![reply]),
        }
    }

    fn handle_idle_sweep(&mut self) {
        let Some(idle_after) = self.policy.idle_timeout() else {
            return;
        };
        let now = Instant::now();
        let now_nanos = elapsed_nanos_since(self.epoch, now);
        let idle_nanos = u64::try_from(idle_after.as_nanos()).unwrap_or(u64::MAX);

        while let Some(expired) = self.idle_queue.pop_due(now) {
            let key = expired.key;
            let expected_gen = expired.value;
            let action = match self.entries.get(&key) {
                Some(KeySlot::Active {
                    activation_id,
                    request_shutdown,
                    tracker,
                    idle_generation,
                    ..
                }) if *idle_generation == expected_gen => {
                    let in_flight = tracker.in_flight();
                    let last_release = tracker.last_release_nanos();
                    let quiet_nanos = now_nanos.saturating_sub(last_release);
                    if in_flight == 0 && quiet_nanos >= idle_nanos {
                        Some(Ok((*activation_id, Arc::clone(request_shutdown))))
                    } else {
                        let remaining = if in_flight > 0 {
                            idle_after
                        } else {
                            Duration::from_nanos(idle_nanos.saturating_sub(quiet_nanos).max(1))
                        };
                        Some(Err(remaining))
                    }
                }
                _ => None,
            };
            match action {
                Some(Ok((activation_id, request_shutdown))) => {
                    let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                    self.entries.insert(
                        key,
                        KeySlot::Retiring {
                            activation_id,
                            waiters: Vec::new(),
                            passivating: true,
                        },
                    );
                }
                Some(Err(remaining)) => {
                    let new_gen = self.schedule_idle_check(key.clone(), remaining);
                    if let Some(KeySlot::Active {
                        idle_generation, ..
                    }) = self.entries.get_mut(&key)
                    {
                        *idle_generation = new_gen;
                    }
                }
                None => {}
            }
        }
    }
}

impl<Actor: RegisteredActor, Key, Factory> Drop for VirtualActorCoordinator<Actor, Key, Factory> {
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Actor, Key, Factory> BehaviorBase for VirtualActorCoordinator<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    BehaviorOf<Actor>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Actor, Key, Factory> Behavior for VirtualActorCoordinator<Actor, Key, Factory>
where
    Actor: RegisteredActor,
    BehaviorOf<Actor>: LaunchOn<AppSpaces> + ShutdownLane<Outermost>,
    Key: Clone + Eq + Hash + Send + Sync + 'static,
    Factory: VirtualActorFactory<Actor, Key>,
{
    type Protocol = MessageProtocol<MailAddr, CoordinatorCommand<Key, ProtocolOf<Actor>>>;
    type Event = CoordinatorEvent<Key, ProtocolOf<Actor>>;
    type Sends = InterpreterRequests<CustodyTask<VirtualCoordinatorJob<Actor, Key>>>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn init(&mut self, _: InitializationTurn) -> BehaviorActed<Self> {
        Ok(Actions::cont())
    }

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let mut jobs = Vec::new();
        let mut should_stop = false;

        match event {
            EventLayer::Owned(ShutdownRequested) => {
                self.stopping = true;
                should_stop = true;
                for (_key, slot) in self.entries.drain() {
                    match slot {
                        KeySlot::Activating { waiters, .. } | KeySlot::Retiring { waiters, .. } => {
                            for waiter in waiters {
                                waiter.respond(Err(LocalCallError::Closed)).publish();
                            }
                        }
                        KeySlot::Active {
                            request_shutdown, ..
                        } => {
                            let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                        }
                        KeySlot::Exhausted => {}
                    }
                }
                self.stop_tx.send_replace(true);
            }
            EventLayer::Inner(EventLayer::Owned(internal)) => match internal {
                CoordinatorInternal::IdleTick { generation } => {
                    if generation == self.armed_tick_gen {
                        self.armed_deadline = None;
                    }
                    self.handle_idle_sweep();
                }
                CoordinatorInternal::Activated {
                    key,
                    activation_id,
                    recipient,
                    request_shutdown,
                } => {
                    if self.stopping {
                        let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                    } else if let Some(KeySlot::Activating {
                        activation_id: expected,
                        waiters,
                    }) = self.entries.remove(&key)
                        && expected == activation_id
                    {
                        let tracker = KeyReplyTracker::new(self.epoch);
                        let idle_generation = match self.policy.idle_timeout() {
                            Some(idle_after) => self.schedule_idle_check(key.clone(), idle_after),
                            None => 0,
                        };
                        let resolved = ResolvedTarget {
                            activation_id,
                            recipient: recipient.clone(),
                            tracker: Arc::clone(&tracker),
                        };
                        self.entries.insert(
                            key,
                            KeySlot::Active {
                                activation_id,
                                recipient,
                                request_shutdown,
                                tracker,
                                idle_generation,
                            },
                        );
                        for waiter in waiters {
                            waiter.respond(Ok(resolved.clone())).publish();
                        }
                    } else {
                        let _ignored = catch_unwind(AssertUnwindSafe(|| (request_shutdown)()));
                    }
                }
                CoordinatorInternal::ActivationFailed { key, activation_id } => {
                    if let Some(KeySlot::Activating {
                        activation_id: expected,
                        waiters,
                    }) = self.entries.remove(&key)
                        && expected == activation_id
                    {
                        for waiter in waiters {
                            waiter.respond(Err(LocalCallError::Closed)).publish();
                        }
                    }
                }
                CoordinatorInternal::Retired {
                    key,
                    activation_id,
                    crashed,
                } => {
                    let existing = match self.entries.get(&key) {
                        Some(
                            KeySlot::Active {
                                activation_id: cur, ..
                            }
                            | KeySlot::Retiring {
                                activation_id: cur, ..
                            }
                            | KeySlot::Activating {
                                activation_id: cur, ..
                            },
                        ) if *cur == activation_id => self.entries.remove(&key),
                        _ => None,
                    };
                    if let Some(slot) = existing {
                        let (waiters, passivating) = match slot {
                            KeySlot::Retiring {
                                waiters,
                                passivating,
                                ..
                            } => (waiters, passivating),
                            KeySlot::Activating { waiters, .. } => (waiters, false),
                            KeySlot::Active { .. } | KeySlot::Exhausted => (Vec::new(), false),
                        };
                        let can_restart = !self.stopping
                            && (!crashed
                                || passivating
                                || self.record_crash_allows_restart(&key, Instant::now()));
                        if !can_restart && crashed && !self.stopping {
                            self.entries.insert(key, KeySlot::Exhausted);
                            for waiter in waiters {
                                waiter.respond(Err(LocalCallError::Closed)).publish();
                            }
                        } else if !waiters.is_empty() && !self.stopping {
                            if let Some(task) = self.spawn_activation(key, waiters) {
                                jobs.push(task);
                            }
                        } else {
                            for waiter in waiters {
                                waiter.respond(Err(LocalCallError::Closed)).publish();
                            }
                        }
                    }
                }
            },
            EventLayer::Inner(EventLayer::Inner(User { message, .. })) => match message {
                CoordinatorCommand::Acquire {
                    key,
                    failed_activation,
                    reply,
                } => {
                    if let Some(task) = self.handle_acquire(key, failed_activation, reply) {
                        jobs.push(task);
                    }
                }
                CoordinatorCommand::Passivate { key, reply } => {
                    let passivated = match self.entries.get(&key) {
                        Some(KeySlot::Active {
                            activation_id,
                            request_shutdown,
                            ..
                        }) => {
                            let act_id = *activation_id;
                            let shutdown = Arc::clone(request_shutdown);
                            let _ignored = catch_unwind(AssertUnwindSafe(|| (shutdown)()));
                            self.entries.insert(
                                key,
                                KeySlot::Retiring {
                                    activation_id: act_id,
                                    waiters: Vec::new(),
                                    passivating: true,
                                },
                            );
                            true
                        }
                        _ => false,
                    };
                    reply.respond(passivated).publish();
                }
                CoordinatorCommand::ActiveCount { reply } => {
                    let active = self
                        .entries
                        .values()
                        .filter(|slot| matches!(slot, KeySlot::Active { .. }))
                        .count();
                    reply.respond(active).publish();
                }
            },
        }

        if should_stop {
            return Ok(Actions::stop());
        }

        if let Some(tick) = self.maybe_arm_idle_tick() {
            jobs.push(tick);
        }
        Ok(if jobs.is_empty() {
            Actions::cont()
        } else {
            Actions::send(InterpreterRequests::new(jobs))
        })
    }
}
