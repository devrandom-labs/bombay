//! Layer 2b credit-paced [`StreamSubscription`] interpreter (`B6`).
//!
//! Bridges any [`StreamSource`] (including `mnesis_store::Subscription` via
//! `MnesisStreamSource` or bounded channels via [`ChannelStreamSource`]) into a
//! pure actor's `Behavior::Event` lane with explicit `GenStage` demand credit.
//!
//! Runs every stream task inside the owning actor's `ActivationTasks` (zero raw
//! `tokio::spawn`, zero `Box<dyn>`, zero `Mutex`). One single `Arc<StreamControl>`
//! per active stream carries atomic credit, cancellation, and completion state.
//! On `D-RETIRE-1` retirement — including actor fold panics — dropping
//! [`StreamSubscription`] latches `retire_tx`, cancelling and dropping every
//! active [`StreamSource`] before `RetirementAssessment::Established` is published.

use core::convert::Infallible;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroU32;
use core::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use std::collections::HashMap;
use std::sync::Arc;

use behavior::{InjectEvent, ItemSettlement};
use communication::ControlSender;
use tokio::sync::{Notify, mpsc, watch};

use crate::capabilities::interpreters::InterpreterFactory;
use crate::local::execution::ActivationTasks;
use crate::local::mailbox::MailboxCapacity;
use crate::ports::stream::{
    StreamCommand, StreamCommandRejection, StreamEndReason, StreamEvent, StreamSource, StreamStep,
};

const STREAM_ACTIVE: u8 = 0;
const STREAM_CANCELLED: u8 = 1;
const STREAM_FINISHED: u8 = 2;

struct StreamControl {
    credit: AtomicU32,
    state: AtomicU8,
    notify: Notify,
}

impl StreamControl {
    fn new(initial_credit: NonZeroU32) -> Self {
        Self {
            credit: AtomicU32::new(initial_credit.get()),
            state: AtomicU8::new(STREAM_ACTIVE),
            notify: Notify::new(),
        }
    }

    fn is_cancelled(&self) -> bool {
        self.state.load(Ordering::Acquire) == STREAM_CANCELLED
    }

    fn is_finished(&self) -> bool {
        self.state.load(Ordering::Acquire) == STREAM_FINISHED
    }

    fn mark_cancelled(&self) {
        let _previous = self.state.compare_exchange(
            STREAM_ACTIVE,
            STREAM_CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        self.notify.notify_one();
    }

    fn mark_finished(&self) {
        self.state.store(STREAM_FINISHED, Ordering::Release);
    }

    fn add_credit(&self, delta: NonZeroU32) {
        let mut current = self.credit.load(Ordering::Acquire);
        loop {
            let next = current.saturating_add(delta.get());
            match self.credit.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.notify.notify_one();
                    return;
                }
                Err(observed) => current = observed,
            }
        }
    }

    fn try_consume_credit(&self) -> bool {
        let mut current = self.credit.load(Ordering::Acquire);
        while current > 0 {
            match self.credit.compare_exchange_weak(
                current,
                current - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
        false
    }

    async fn wait_cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

/// Actor-local credit-paced stream interpreter (`B6`).
///
/// Pair with an actor via `actor.with_interpreter(StreamSubscription::factory())`.
/// Dropping [`StreamSubscription`] during `D-RETIRE-1` retirement signals every
/// open stream task to stop and drop its source before retirement settles.
pub struct StreamSubscription<Id, Source> {
    streams: HashMap<Id, Arc<StreamControl>>,
    retire_tx: watch::Sender<bool>,
    _source: PhantomData<fn() -> Source>,
}

impl<Id, Source> Default for StreamSubscription<Id, Source> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Id, Source> StreamSubscription<Id, Source> {
    /// Construct a fresh actor-local [`StreamSubscription`] interpreter.
    #[must_use]
    pub fn new() -> Self {
        let (retire_tx, _rx) = watch::channel(false);
        Self {
            streams: HashMap::new(),
            retire_tx,
            _source: PhantomData,
        }
    }

    /// Return a stateless [`InterpreterFactory`] constructing one
    /// [`StreamSubscription`] per actor activation.
    #[must_use]
    pub const fn factory() -> StreamSubscriptionFactory<Id, Source> {
        StreamSubscriptionFactory(PhantomData)
    }
}

impl<Id, Source> Drop for StreamSubscription<Id, Source> {
    fn drop(&mut self) {
        self.retire_tx.send_replace(true);
    }
}

/// Zero-size [`InterpreterFactory`] producing one [`StreamSubscription<Id, Source>`]
/// per actor activation (`B6`).
pub struct StreamSubscriptionFactory<Id, Source>(PhantomData<fn() -> (Id, Source)>);

impl<Id, Source> Clone for StreamSubscriptionFactory<Id, Source> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Id, Source> Copy for StreamSubscriptionFactory<Id, Source> {}

impl<Id: Send + 'static, Source: Send + 'static> InterpreterFactory
    for StreamSubscriptionFactory<Id, Source>
{
    type Interpreter = StreamSubscription<Id, Source>;

    fn create(&self) -> Self::Interpreter {
        StreamSubscription::new()
    }
}

/// Bounded channel-backed [`StreamSource`] delivering pre-tagged [`StreamStep`] values (`B6`).
pub struct ChannelStreamSource<Item> {
    receiver: mpsc::Receiver<StreamStep<Item, Infallible>>,
}

impl<Item> ChannelStreamSource<Item> {
    /// Wrap a bounded `mpsc::Receiver` as a credit-paced [`StreamSource`].
    #[must_use]
    pub const fn new(receiver: mpsc::Receiver<StreamStep<Item, Infallible>>) -> Self {
        Self { receiver }
    }
}

impl<Item: Send + 'static> StreamSource for ChannelStreamSource<Item> {
    type Item = Item;
    type Error = Infallible;

    async fn next_step(&mut self) -> StreamStep<Self::Item, Self::Error> {
        match self.receiver.recv().await {
            Some(step) => step,
            None => StreamStep::Completed,
        }
    }
}

impl<Id, Source> StreamSubscription<Id, Source>
where
    Id: Clone + Eq + Hash + Send + 'static,
    Source: StreamSource,
{
    pub(crate) fn interpret_command<Event, Path>(
        &mut self,
        command: StreamCommand<Id, Source>,
        control: &ControlSender<Event>,
        tasks: &mut ActivationTasks<Event>,
        mailbox_capacity: MailboxCapacity,
    ) -> ItemSettlement<StreamCommand<Id, Source>, (), StreamCommandRejection, behavior::Never>
    where
        Event: InjectEvent<StreamEvent<Id, Source::Item>, Path> + Send + 'static,
    {
        self.streams.retain(|_, entry| !entry.is_finished());
        match command {
            StreamCommand::Open {
                id,
                source,
                initial_credit,
            } => {
                if self.streams.contains_key(&id) {
                    return ItemSettlement::Rejected {
                        item: StreamCommand::Open {
                            id,
                            source,
                            initial_credit,
                        },
                        reason: StreamCommandRejection::DuplicateId,
                    };
                }
                if tasks.len() >= mailbox_capacity.get() {
                    return ItemSettlement::Rejected {
                        item: StreamCommand::Open {
                            id,
                            source,
                            initial_credit,
                        },
                        reason: StreamCommandRejection::CapacityFull,
                    };
                }
                let state = Arc::new(StreamControl::new(initial_credit));
                let retire_rx = self.retire_tx.subscribe();
                self.streams.insert(id.clone(), Arc::clone(&state));
                let control = control.clone();
                tasks.spawn(async move {
                    run_stream_custodian::<Id, Source, Event, Path>(StreamCustodianInputs {
                        id,
                        source,
                        state,
                        retire_rx,
                        control,
                    })
                    .await;
                    Ok(())
                });
                ItemSettlement::Accepted(())
            }
            StreamCommand::GrantCredit { id, items } => {
                let Some(stream) = self.streams.get(&id) else {
                    return ItemSettlement::Rejected {
                        item: StreamCommand::GrantCredit { id, items },
                        reason: StreamCommandRejection::UnknownId,
                    };
                };
                stream.add_credit(items);
                ItemSettlement::Accepted(())
            }
            StreamCommand::Cancel { id } => {
                let Some(stream) = self.streams.remove(&id) else {
                    return ItemSettlement::Rejected {
                        item: StreamCommand::Cancel { id },
                        reason: StreamCommandRejection::UnknownId,
                    };
                };
                stream.mark_cancelled();
                ItemSettlement::Accepted(())
            }
        }
    }
}

struct StreamCustodianInputs<Id, Source, Event> {
    id: Id,
    source: Source,
    state: Arc<StreamControl>,
    retire_rx: watch::Receiver<bool>,
    control: ControlSender<Event>,
}

struct FinishGuard(Arc<StreamControl>);

impl Drop for FinishGuard {
    fn drop(&mut self) {
        self.0.mark_finished();
    }
}

enum CreditWaitOutcome {
    Granted,
    Cancelled,
    Retired,
}

async fn wait_flag(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

async fn wait_for_credit(
    state: &StreamControl,
    retire_rx: &mut watch::Receiver<bool>,
) -> CreditWaitOutcome {
    loop {
        if *retire_rx.borrow_and_update() {
            return CreditWaitOutcome::Retired;
        }
        if state.is_cancelled() {
            return CreditWaitOutcome::Cancelled;
        }
        let notified = state.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if state.is_cancelled() {
            return CreditWaitOutcome::Cancelled;
        }
        if state.try_consume_credit() {
            return CreditWaitOutcome::Granted;
        }
        tokio::select! {
            biased;
            () = wait_flag(retire_rx) => return CreditWaitOutcome::Retired,
            () = &mut notified => {}
        }
    }
}

fn inject_stream_event<Id, Item, Event, Path>(
    control: &ControlSender<Event>,
    event: StreamEvent<Id, Item>,
) -> bool
where
    Event: InjectEvent<StreamEvent<Id, Item>, Path> + Send + 'static,
{
    control.send(Event::inject_at(event)).is_ok()
}

async fn run_stream_custodian<Id, Source, Event, Path>(
    mut inputs: StreamCustodianInputs<Id, Source, Event>,
) where
    Id: Clone + Send + 'static,
    Source: StreamSource,
    Event: InjectEvent<StreamEvent<Id, Source::Item>, Path> + Send + 'static,
{
    let _finish = FinishGuard(Arc::clone(&inputs.state));
    loop {
        match wait_for_credit(&inputs.state, &mut inputs.retire_rx).await {
            CreditWaitOutcome::Retired => return,
            CreditWaitOutcome::Cancelled => {
                let _delivered = inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::Ended {
                        id: inputs.id,
                        reason: StreamEndReason::Cancelled,
                    },
                );
                return;
            }
            CreditWaitOutcome::Granted => {}
        }

        let step = tokio::select! {
            biased;
            () = wait_flag(&mut inputs.retire_rx) => return,
            () = inputs.state.wait_cancelled() => {
                let _delivered = inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::Ended {
                        id: inputs.id,
                        reason: StreamEndReason::Cancelled,
                    },
                );
                return;
            }
            next = inputs.source.next_step() => next,
        };

        match step {
            StreamStep::Item(item) => {
                if !inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::Item {
                        id: inputs.id.clone(),
                        item,
                    },
                ) {
                    return;
                }
            }
            StreamStep::ReachedLiveTail => {
                // Control milestone does not burn item demand credit.
                inputs.state.add_credit(NonZeroU32::MIN);
                if !inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::ReachedLiveTail {
                        id: inputs.id.clone(),
                    },
                ) {
                    return;
                }
            }
            StreamStep::Completed => {
                let _delivered = inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::Ended {
                        id: inputs.id,
                        reason: StreamEndReason::Completed,
                    },
                );
                return;
            }
            StreamStep::Failed(error) => {
                let _delivered = inject_stream_event::<Id, Source::Item, Event, Path>(
                    &inputs.control,
                    StreamEvent::Ended {
                        id: inputs.id,
                        reason: StreamEndReason::SourceFailed {
                            message: error.to_string().into_boxed_str(),
                        },
                    },
                );
                return;
            }
        }
    }
}
