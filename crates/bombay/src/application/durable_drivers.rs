//! Supervised event-driven runtime drivers for `MnesisOutbox` and `MnesisReminders` (`B8`).
//!
//! Each driver runs as an application-custodied root behavior (zero raw `tokio::spawn`,
//! zero `Box<dyn>`, zero `Mutex`) subscribing directly to `mnesis_store::Subscription`
//! (`WakeSource`) with zero idle polling and scheduling retry/due deadlines through
//! `timers::TimerQueue`.

use core::future::Future;
use core::pin::pin;
use core::time::Duration;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EventLayer, InitializationTurn,
    InterpreterRequests, MessageProtocol, Never, NoBirths, User,
};
use behavior_actors::ShutdownRequested;
use communication::ControlSender;
use futures_util::{FutureExt, StreamExt};
use mnesis_store::inbox::PolicyInbox;
use mnesis_store::{RawEventStore, Step, Store, StreamKey, Subscription, WakeSource};
use timers::TimerQueue;
use tokio::sync::watch;
use tokio::task::yield_now;

use crate::address::MailAddr;
use crate::capabilities::interpreters::{CustodyRunnable, CustodyTask};
use crate::domain::durable::HostingEpoch;
use crate::durable::mnesis_port::{IdOf, Mnesis};
use crate::durable::placement::Assignments;
use crate::durable::{EventCodec, Hosted, MnesisOutbox, MnesisReminders, OutboxStreamAddressing};
use crate::launch::keep_unread;
use crate::local::outbox_relay::{OutboxRelay, OutboxRelayConfig};
use crate::local::reminder_dispatcher::{
    PaginationStatus, ReminderDispatcher, ReminderDispatcherConfig,
};
use crate::ports::outbox::{OutboxClock, OutboxTransportPort, OwnedStreamScope, SystemOutboxClock};
use crate::ports::reminder::{PersistentClockPort, ReminderDeliveryPort, SystemPersistentClock};

use super::Custody;
use super::registration::{StartupRefusal, start_root};

const DEDICATED_FAMILY_PREFIX: &[u8] = b"bombay/durable/family/v1\0";
const NAMESPACED_STREAM_PREFIX: &[u8] = b"bombay/durable/stream/v1\0";

async fn wait_stopped(stop_rx: &mut watch::Receiver<bool>) {
    while !*stop_rx.borrow_and_update() {
        if stop_rx.changed().await.is_err() {
            break;
        }
    }
}

type DriverEvent = EventLayer<ShutdownRequested, User<MailAddr, Never>>;

/// Default marker when an aggregate registers no automatic outbox driver.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoOutboxDriver;

/// Configured event-driven outbox driver specification on [`AggregateHosting`](super::AggregateHosting) (`B8`).
pub struct ConfiguredOutboxDriver<Transport, Clock = SystemOutboxClock> {
    pub(crate) transport: Arc<Transport>,
    pub(crate) clock: Arc<Clock>,
    pub(crate) config: OutboxRelayConfig,
}

impl<Transport> ConfiguredOutboxDriver<Transport, SystemOutboxClock> {
    pub(crate) fn standard(transport: Transport) -> Self {
        Self {
            transport: Arc::new(transport),
            clock: Arc::new(SystemOutboxClock),
            config: OutboxRelayConfig::standard(),
        }
    }
}

impl<Transport, Clock> ConfiguredOutboxDriver<Transport, Clock> {
    pub(crate) fn with_config(
        transport: Transport,
        clock: Clock,
        config: OutboxRelayConfig,
    ) -> Self {
        Self {
            transport: Arc::new(transport),
            clock: Arc::new(clock),
            config,
        }
    }
}

/// Default marker when an aggregate registers no automatic reminder driver.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoReminderDriver;

/// Configured event-driven reminder driver specification on [`AggregateHosting`](super::AggregateHosting) (`B8`).
pub struct ConfiguredReminderDriver<Delivery, Clock = SystemPersistentClock> {
    pub(crate) delivery: Arc<Delivery>,
    pub(crate) clock: Arc<Clock>,
    pub(crate) config: ReminderDispatcherConfig,
}

impl<Delivery> ConfiguredReminderDriver<Delivery, SystemPersistentClock> {
    pub(crate) fn standard(delivery: Delivery) -> Self {
        Self {
            delivery: Arc::new(delivery),
            clock: Arc::new(SystemPersistentClock),
            config: ReminderDispatcherConfig::standard(),
        }
    }
}

impl<Delivery, Clock> ConfiguredReminderDriver<Delivery, Clock> {
    pub(crate) fn with_config(
        delivery: Delivery,
        clock: Clock,
        config: ReminderDispatcherConfig,
    ) -> Self {
        Self {
            delivery: Arc::new(delivery),
            clock: Arc::new(clock),
            config,
        }
    }
}

/// Static starter contract for optional outbox drivers on `HostedAggregate`.
pub(crate) trait StartOutboxDriver<Backend, A, Codec, Authority>: Send + 'static
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn start_outbox_driver<'a>(
        self,
        port: &'a Mnesis<Backend, A, Codec, Authority>,
        custody: &'a mut Custody,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + 'a;
}

impl<Backend, A, Codec, Authority> StartOutboxDriver<Backend, A, Codec, Authority>
    for NoOutboxDriver
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn start_outbox_driver<'a>(
        self,
        _port: &'a Mnesis<Backend, A, Codec, Authority>,
        _custody: &'a mut Custody,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

impl<Backend, A, Codec, Authority, Transport, Clock> StartOutboxDriver<Backend, A, Codec, Authority>
    for ConfiguredOutboxDriver<Transport, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    async fn start_outbox_driver<'a>(
        self,
        port: &'a Mnesis<Backend, A, Codec, Authority>,
        custody: &'a mut Custody,
    ) -> Result<(), StartupRefusal> {
        let store = port.family.store.clone();
        let addressing = port.outbox_addressing();
        let outbox = Arc::new(port.outbox());
        let relay = OutboxRelay::new(outbox, self.transport, self.config);
        let (stop_tx, stop_rx) = watch::channel(false);
        let actor = OutboxDriverCustodian {
            job: Some(OutboxDriverJob {
                store,
                addressing,
                relay,
                clock: self.clock,
                stop_rx,
            }),
            stop_tx,
        };
        let label = "OutboxDriverCustodian";
        let root = start_root(label, actor, Box::new(keep_unread), custody)
            .await
            .map_err(|err| err.of(label))?;
        custody.track_internal_pre_family(root.running);
        Ok(())
    }
}

/// Static starter contract for optional reminder drivers on `HostedAggregate`.
pub(crate) trait StartReminderDriver<Backend, A, Codec, Authority>: Send + 'static
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn start_reminder_driver<'a>(
        self,
        port: &'a Mnesis<Backend, A, Codec, Authority>,
        custody: &'a mut Custody,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + 'a;
}

impl<Backend, A, Codec, Authority> StartReminderDriver<Backend, A, Codec, Authority>
    for NoReminderDriver
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
{
    fn start_reminder_driver<'a>(
        self,
        _port: &'a Mnesis<Backend, A, Codec, Authority>,
        _custody: &'a mut Custody,
    ) -> impl Future<Output = Result<(), StartupRefusal>> + Send + 'a {
        core::future::ready(Ok(()))
    }
}

impl<Backend, A, Codec, Authority, Delivery, Clock>
    StartReminderDriver<Backend, A, Codec, Authority> for ConfiguredReminderDriver<Delivery, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    async fn start_reminder_driver<'a>(
        self,
        port: &'a Mnesis<Backend, A, Codec, Authority>,
        custody: &'a mut Custody,
    ) -> Result<(), StartupRefusal> {
        let store = port.family.store.clone();
        let addressing = port.outbox_addressing();
        let reminders = Arc::new(port.reminders());
        let dispatcher = ReminderDispatcher::new(reminders, self.delivery, self.config);
        let (stop_tx, stop_rx) = watch::channel(false);
        let actor = ReminderDriverCustodian {
            job: Some(ReminderDriverJob {
                store,
                addressing,
                dispatcher,
                clock: self.clock,
                stop_rx,
            }),
            stop_tx,
        };
        let label = "ReminderDriverCustodian";
        let root = start_root(label, actor, Box::new(keep_unread), custody)
            .await
            .map_err(|err| err.of(label))?;
        custody.track_internal_pre_family(root.running);
        Ok(())
    }
}

struct OutboxDriverJob<Backend: PolicyInbox + 'static, Transport: OutboxTransportPort, Clock> {
    store: Store<Backend>,
    addressing: OutboxStreamAddressing,
    relay: OutboxRelay<MnesisOutbox<Backend>, Transport>,
    clock: Arc<Clock>,
    stop_rx: watch::Receiver<bool>,
}

impl<Backend, Transport, Clock> CustodyRunnable<DriverEvent>
    for OutboxDriverJob<Backend, Transport, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    fn run(self, _control: ControlSender<DriverEvent>) -> impl Future<Output = ()> + Send {
        run_outbox_driver(
            self.store,
            self.addressing,
            self.relay,
            self.clock,
            self.stop_rx,
        )
    }
}

struct OutboxDriverCustodian<Backend: PolicyInbox + 'static, Transport: OutboxTransportPort, Clock>
{
    job: Option<OutboxDriverJob<Backend, Transport, Clock>>,
    stop_tx: watch::Sender<bool>,
}

impl<Backend: PolicyInbox + 'static, Transport: OutboxTransportPort, Clock> Drop
    for OutboxDriverCustodian<Backend, Transport, Clock>
{
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Backend, Transport, Clock> BehaviorBase for OutboxDriverCustodian<Backend, Transport, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Backend, Transport, Clock> Behavior for OutboxDriverCustodian<Backend, Transport, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = DriverEvent;
    type Sends = InterpreterRequests<CustodyTask<OutboxDriverJob<Backend, Transport, Clock>>>;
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

struct ReminderDriverJob<Backend: PolicyInbox + 'static, Delivery: ReminderDeliveryPort, Clock> {
    store: Store<Backend>,
    addressing: OutboxStreamAddressing,
    dispatcher: ReminderDispatcher<MnesisReminders<Backend>, Delivery>,
    clock: Arc<Clock>,
    stop_rx: watch::Receiver<bool>,
}

impl<Backend, Delivery, Clock> CustodyRunnable<DriverEvent>
    for ReminderDriverJob<Backend, Delivery, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    fn run(self, _control: ControlSender<DriverEvent>) -> impl Future<Output = ()> + Send {
        run_reminder_driver(
            self.store,
            self.addressing,
            self.dispatcher,
            self.clock,
            self.stop_rx,
        )
    }
}

struct ReminderDriverCustodian<
    Backend: PolicyInbox + 'static,
    Delivery: ReminderDeliveryPort,
    Clock,
> {
    job: Option<ReminderDriverJob<Backend, Delivery, Clock>>,
    stop_tx: watch::Sender<bool>,
}

impl<Backend: PolicyInbox + 'static, Delivery: ReminderDeliveryPort, Clock> Drop
    for ReminderDriverCustodian<Backend, Delivery, Clock>
{
    fn drop(&mut self) {
        self.stop_tx.send_replace(true);
    }
}

impl<Backend, Delivery, Clock> BehaviorBase for ReminderDriverCustodian<Backend, Delivery, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Backend, Delivery, Clock> Behavior for ReminderDriverCustodian<Backend, Delivery, Clock>
where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    type Protocol = MessageProtocol<MailAddr, Never>;
    type Event = DriverEvent;
    type Sends = InterpreterRequests<CustodyTask<ReminderDriverJob<Backend, Delivery, Clock>>>;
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

fn scope_from_stream_key(
    addressing: &OutboxStreamAddressing,
    stream: &StreamKey,
) -> Option<OwnedStreamScope> {
    let bytes = stream.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    match addressing {
        OutboxStreamAddressing::Dedicated => {
            if bytes.starts_with(DEDICATED_FAMILY_PREFIX)
                || bytes.starts_with(NAMESPACED_STREAM_PREFIX)
            {
                return None;
            }
            Some(addressing.scope_for_entity_id(bytes))
        }
        OutboxStreamAddressing::AssignedExisting { .. } => {
            Some(addressing.scope_for_entity_id(bytes))
        }
        OutboxStreamAddressing::DedicatedFamily(family) => {
            let cursor = bytes.strip_prefix(DEDICATED_FAMILY_PREFIX)?;
            let (len_bytes, rest) = cursor.split_at_checked(8)?;
            let len_arr: [u8; 8] = len_bytes.try_into().ok()?;
            let expected_len = usize::try_from(u64::from_be_bytes(len_arr)).ok()?;
            let family_bytes = family.as_str().as_bytes();
            if expected_len != family_bytes.len() {
                return None;
            }
            let (matched, entity_id) = rest.split_at_checked(expected_len)?;
            if matched != family_bytes || entity_id.is_empty() {
                return None;
            }
            Some(addressing.scope_for_entity_id(entity_id))
        }
        OutboxStreamAddressing::Namespaced(namespace) => namespace
            .entity_id_from_stream_bytes(bytes)
            .map(|entity_id| addressing.scope_for_entity_id(entity_id)),
    }
}

struct DriverSchedule {
    pending: BTreeSet<OwnedStreamScope>,
    timers: TimerQueue<Instant, OwnedStreamScope, u64>,
    next_generation: u64,
}

impl DriverSchedule {
    fn new() -> Self {
        Self {
            pending: BTreeSet::new(),
            timers: TimerQueue::new(),
            next_generation: 0,
        }
    }

    fn enqueue(&mut self, scope: OwnedStreamScope) {
        self.pending.insert(scope);
    }

    fn pop_expired(&mut self) {
        while let Some(expired) = self.timers.pop_due(Instant::now()) {
            self.pending.insert(expired.key);
        }
    }

    fn schedule_after(&mut self, scope: OwnedStreamScope, delay: Duration) {
        if let Some(deadline) = Instant::now().checked_add(delay) {
            self.next_generation = self.next_generation.saturating_add(1);
            let _scheduled = self.timers.schedule(scope, deadline, self.next_generation);
        }
    }
}

async fn catch_up_driver_scopes<Cursor, Pos, Env, Err>(
    cursor: &mut core::pin::Pin<&mut Cursor>,
    addressing: &OutboxStreamAddressing,
    schedule: &mut DriverSchedule,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool
where
    Cursor: futures_util::Stream<Item = Result<Step<(Pos, mnesis_store::StreamKey, Env)>, Err>>,
{
    loop {
        if *stop_rx.borrow() {
            return false;
        }
        tokio::select! {
            biased;
            () = wait_stopped(stop_rx) => return false,
            item = cursor.next() => {
                match item {
                    Some(Ok(Step::Event((_pos, stream_key, _env)))) => {
                        if let Some(scope) = scope_from_stream_key(addressing, &stream_key) {
                            schedule.enqueue(scope);
                        }
                    }
                    Some(Ok(Step::CaughtUp) | Err(_)) | None => return true,
                }
            }
        }
    }
}

fn drain_ready_cursor_scopes<Cursor, Pos, Env, Err>(
    cursor: &mut core::pin::Pin<&mut Cursor>,
    addressing: &OutboxStreamAddressing,
    schedule: &mut DriverSchedule,
) where
    Cursor: futures_util::Stream<Item = Result<Step<(Pos, mnesis_store::StreamKey, Env)>, Err>>,
{
    while let Some(Some(Ok(step))) = cursor.next().now_or_never() {
        if let Step::Event((_pos, stream_key, _env)) = step
            && let Some(scope) = scope_from_stream_key(addressing, &stream_key)
        {
            schedule.enqueue(scope);
        }
    }
}

async fn await_next_driver_wake<Cursor, Pos, Env, Err>(
    cursor: &mut core::pin::Pin<&mut Cursor>,
    addressing: &OutboxStreamAddressing,
    schedule: &mut DriverSchedule,
    stop_rx: &mut watch::Receiver<bool>,
) -> bool
where
    Cursor: futures_util::Stream<Item = Result<Step<(Pos, mnesis_store::StreamKey, Env)>, Err>>,
{
    let next_timer = schedule.timers.next_deadline();
    tokio::select! {
        biased;
        () = wait_stopped(stop_rx) => false,
        item = cursor.next() => match item {
            Some(Ok(Step::Event((_pos, stream_key, _env)))) => {
                if let Some(scope) = scope_from_stream_key(addressing, &stream_key) {
                    schedule.enqueue(scope);
                }
                true
            }
            Some(Ok(Step::CaughtUp)) => true,
            Some(Err(_)) | None => false,
        },
        () = async {
            match next_timer {
                Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
                None => core::future::pending::<()>().await,
            }
        } => {
            schedule.pop_expired();
            true
        }
    }
}

async fn run_outbox_driver<Backend, Transport, Clock>(
    store: Store<Backend>,
    addressing: OutboxStreamAddressing,
    relay: OutboxRelay<MnesisOutbox<Backend>, Transport>,
    clock: Arc<Clock>,
    mut stop_rx: watch::Receiver<bool>,
) where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    let Ok(cursor) = Subscription::new(&store).subscribe_all(None) else {
        return;
    };
    let mut cursor = pin!(cursor);
    let mut schedule = DriverSchedule::new();

    if !catch_up_driver_scopes(&mut cursor, &addressing, &mut schedule, &mut stop_rx).await {
        return;
    }

    while !*stop_rx.borrow() {
        drain_ready_cursor_scopes(&mut cursor, &addressing, &mut schedule);
        schedule.pop_expired();
        if let Some(scope) = schedule.pending.pop_first() {
            drain_one_outbox_scope(&store, &addressing, &relay, &*clock, scope, &mut schedule)
                .await;
            yield_now().await;
            continue;
        }
        if !await_next_driver_wake(&mut cursor, &addressing, &mut schedule, &mut stop_rx).await {
            return;
        }
    }
}

async fn drain_one_outbox_scope<Backend, Transport, Clock>(
    store: &Store<Backend>,
    addressing: &OutboxStreamAddressing,
    relay: &OutboxRelay<MnesisOutbox<Backend>, Transport>,
    clock: &Clock,
    scope: OwnedStreamScope,
    schedule: &mut DriverSchedule,
) where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    Transport: OutboxTransportPort,
    Clock: OutboxClock,
{
    let Some(stream) = addressing.stream_key(&scope) else {
        return;
    };
    let Ok(policy_read) = store.raw().read_policy(&stream, None).await else {
        return;
    };
    let Some(epoch) = policy_read.epoch.map(HostingEpoch::new) else {
        return;
    };
    let Ok(report) = relay.drain_origin(&scope, epoch, clock.now()).await else {
        return;
    };
    let batch_limit = relay.config().batch_limit().get();
    let made_progress = report.published > 0 || report.reconciling > 0;
    if made_progress && report.inspected >= batch_limit {
        schedule.enqueue(scope);
    } else if report.retried > 0
        || report.awaiting > 0
        || report.uncertain > 0
        || !report.failures.is_empty()
    {
        let backoff = relay
            .config()
            .retry()
            .backoff_for_attempt(1)
            .min(relay.config().poll_interval());
        schedule.schedule_after(scope, backoff);
    }
}

async fn run_reminder_driver<Backend, Delivery, Clock>(
    store: Store<Backend>,
    addressing: OutboxStreamAddressing,
    dispatcher: ReminderDispatcher<MnesisReminders<Backend>, Delivery>,
    clock: Arc<Clock>,
    mut stop_rx: watch::Receiver<bool>,
) where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    <Backend as RawEventStore>::AllStream: Unpin,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    let Ok(cursor) = Subscription::new(&store).subscribe_all(None) else {
        return;
    };
    let mut cursor = pin!(cursor);
    let mut schedule = DriverSchedule::new();

    if !catch_up_driver_scopes(&mut cursor, &addressing, &mut schedule, &mut stop_rx).await {
        return;
    }

    while !*stop_rx.borrow() {
        drain_ready_cursor_scopes(&mut cursor, &addressing, &mut schedule);
        schedule.pop_expired();
        if let Some(scope) = schedule.pending.pop_first() {
            drain_one_reminder_scope(
                &store,
                &addressing,
                &dispatcher,
                &*clock,
                scope,
                &mut schedule,
            )
            .await;
            yield_now().await;
            continue;
        }
        if !await_next_driver_wake(&mut cursor, &addressing, &mut schedule, &mut stop_rx).await {
            return;
        }
    }
}

async fn drain_one_reminder_scope<Backend, Delivery, Clock>(
    store: &Store<Backend>,
    addressing: &OutboxStreamAddressing,
    dispatcher: &ReminderDispatcher<MnesisReminders<Backend>, Delivery>,
    clock: &Clock,
    scope: OwnedStreamScope,
    schedule: &mut DriverSchedule,
) where
    Backend: PolicyInbox + WakeSource<Error: Send + Sync + 'static> + 'static,
    Delivery: ReminderDeliveryPort,
    Clock: PersistentClockPort,
{
    let Some(stream) = addressing.stream_key(&scope) else {
        return;
    };
    let Ok(policy_read) = store.raw().read_policy(&stream, None).await else {
        return;
    };
    let Some(epoch) = policy_read.epoch.map(HostingEpoch::new) else {
        return;
    };
    let Ok(report) = dispatcher.drain_scope(&scope, epoch, clock.now()).await else {
        return;
    };
    let made_progress = report.consumed > 0
        || report.rejected > 0
        || report.deduplicated > 0
        || report.replay_pending > 0;
    if report.fenced_by.flatten().is_some()
        || report.replay_pending > 0
        || (made_progress && report.pagination == PaginationStatus::HasMore)
    {
        schedule.enqueue(scope);
    } else if let Some(next_due) = report.next_due {
        let now_ms = clock.now().unix_millis();
        let delay_ms = next_due.unix_millis().saturating_sub(now_ms);
        let delay = Duration::from_millis(delay_ms).min(dispatcher.config().poll_interval());
        schedule.schedule_after(scope, delay);
    } else if report.deferred > 0 || !report.failures.is_empty() {
        schedule.schedule_after(scope, dispatcher.config().poll_interval());
    }
}
