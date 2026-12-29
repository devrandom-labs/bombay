//! Bounded, cooperatively cancelled, non-blocking background effects (`Answer::pipe`).

use core::future::Future;
use core::num::NonZeroUsize;
use core::ops::ControlFlow;
use core::pin::Pin;
use core::task::{Context, Poll};

use behavior::{Behavior, InjectEvent, Protocol};

use super::{
    ActorAnswer, ActorAnswerKind, ActorContinuation, Answer, Continuity, Erased, IntoMethodAnswer,
    Publish, PublishOutcome, ReadyStep, publish_step,
};
use crate::address::MailAddr;
use crate::capabilities::ApplicationCapabilities;
pub use crate::local::execution::PipeRefusal;

/// How a piped future enters its actor's task table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PipeAdmission {
    /// Beside fewer than this many other [`Answer::pipe`] futures.
    Below(NonZeroUsize),
    /// The runtime's own step. It counts against no limit an actor names, and
    /// once started it ends even when the actor retires meanwhile.
    #[cfg(feature = "remote")]
    Runtime,
}

/// A background future whose outcome folds back into `Actor` in an independent
/// turn without blocking the actor's mailbox while pending.
pub(super) struct Piped<Fut: Future, OnOutcome> {
    admission: PipeAdmission,
    future: Option<Pin<Box<Fut>>>,
    outcome: Option<Result<Fut::Output, PipeRefusal>>,
    on_outcome: Option<OnOutcome>,
}

// The future is boxed and nothing else is pin-projected.
impl<Fut: Future, OnOutcome> Unpin for Piped<Fut, OnOutcome> {}

impl<Fut: Future, OnOutcome> Piped<Fut, OnOutcome> {
    fn new(admission: PipeAdmission, future: Fut, on_outcome: OnOutcome) -> Self {
        Self {
            admission,
            future: Some(Box::pin(future)),
            outcome: None,
            on_outcome: Some(on_outcome),
        }
    }
}

impl<Actor, Fut, Out, OnOutcome> Publish<Actor> for Piped<Fut, OnOutcome>
where
    Fut: Future + Send,
    Fut::Output: Send,
    OnOutcome: FnOnce(&mut Actor, Result<Fut::Output, PipeRefusal>) -> Out + Send,
    Out: IntoMethodAnswer<Actor>,
{
    fn continuity(&self) -> Continuity {
        Continuity::Piped
    }

    fn pipe_admission(&self) -> Option<PipeAdmission> {
        Some(self.admission)
    }

    fn refuse_pipe(mut self: Pin<&mut Self>, refusal: PipeRefusal) {
        self.future = None;
        self.outcome = Some(Err(refusal));
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        let Some(future) = self.future.as_mut() else {
            return Poll::Ready(PublishOutcome::Published);
        };
        let Poll::Ready(value) = future.as_mut().poll(context) else {
            return Poll::Pending;
        };
        self.future = None;
        self.outcome = Some(Ok(value));
        Poll::Ready(PublishOutcome::ReadyToContinue)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, actor: &mut Actor) -> ActorAnswer<Actor> {
        match (self.on_outcome.take(), self.outcome.take()) {
            (Some(on_outcome), Some(outcome)) => on_outcome(actor, outcome).into_method_answer(),
            _ => ActorAnswer::deferred(),
        }
    }
}

#[cfg(feature = "remote")]
const fn identity_mut<Outer>(outer: &mut Outer) -> &mut Outer {
    outer
}

/// Projects a topic-pull step of `Inner` onto `Outer` while preserving
/// non-blocking [`Answer::pipe`] admission, `limit` checks, and `O(1)`
/// retirement cancellation, notifying `Outer` whenever a continuation of that
/// pull resumes.
#[cfg(feature = "remote")]
struct WithinPull<Inner, Outer> {
    step: Erased<Inner>,
    inner: fn(&mut Outer) -> &mut Inner,
    mark_pull: fn(&mut Outer),
}

#[cfg(feature = "remote")]
impl<Inner: 'static, Outer: 'static> Publish<Outer> for WithinPull<Inner, Outer> {
    fn continuity(&self) -> Continuity {
        self.step.continuity()
    }

    fn pipe_admission(&self) -> Option<PipeAdmission> {
        self.step.pipe_admission()
    }

    fn refuse_pipe(mut self: Pin<&mut Self>, refusal: PipeRefusal) {
        self.step.as_mut().refuse_pipe(refusal);
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        self.step.as_mut().poll_publish(context)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, actor: &mut Outer) -> ActorAnswer<Outer> {
        let inner = self.inner;
        let mark_pull = self.mark_pull;
        mark_pull(actor);
        self.step
            .as_mut()
            .apply_continuation(inner(actor))
            .within_pull(inner, mark_pull)
    }
}

#[cfg(feature = "remote")]
struct WithinIndependentPull<Outer> {
    step: Erased<()>,
    mark_pull: fn(&mut Outer),
}

#[cfg(feature = "remote")]
impl<Outer: 'static> Publish<Outer> for WithinIndependentPull<Outer> {
    fn continuity(&self) -> Continuity {
        self.step.continuity()
    }

    fn pipe_admission(&self) -> Option<PipeAdmission> {
        self.step.pipe_admission()
    }

    fn refuse_pipe(mut self: Pin<&mut Self>, refusal: PipeRefusal) {
        self.step.as_mut().refuse_pipe(refusal);
    }

    fn poll_publish(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<PublishOutcome> {
        self.step.as_mut().poll_publish(context)
    }

    fn apply_continuation(mut self: Pin<&mut Self>, actor: &mut Outer) -> ActorAnswer<Outer> {
        let mark_pull = self.mark_pull;
        mark_pull(actor);
        let mut unit = ();
        self.step
            .as_mut()
            .apply_continuation(&mut unit)
            .into_actor::<Outer>()
            .within_pull(identity_mut, mark_pull)
    }
}

impl Answer {
    /// Start `future` under bounded Driver custody, release the actor's turn
    /// immediately so subsequent mailbox messages execute without head-of-line
    /// blocking, and pass `Ok(output)` (or a synchronous [`PipeRefusal`]) to
    /// `on_outcome` on `&mut Actor` in a later turn.
    ///
    /// At most `limit` piped futures may be in flight or awaiting delivery on
    /// the actor activation at once; exceeding `limit` or the actor's
    /// activation task capacity invokes `on_outcome` with `Err(PipeRefusal)`
    /// ahead of the mailbox without polling `future`.
    ///
    /// Because other mailbox calls, ticks, or timers may mutate `&mut Actor`
    /// while `future` is pending, `on_outcome` must re-check any mutable
    /// invariants rather than assuming state remained unchanged since the pipe
    /// was admitted. On `.workers(n)` and `.keyed_workers::<K>(n)` pools, a
    /// worker slot stays assigned until every piped continuation of that call
    /// settles so pool concurrency bounds cover in-flight piped work. On
    /// `TopicActor` `on_message` and `on_notice` handlers, RPC calls remain
    /// non-blocking while replayable topic checkpoints and pull credit wait
    /// until piped continuations of that delivery settle. When the actor
    /// retires or restarts under supervision, in-flight piped futures cancel
    /// cooperatively in `O(1)` memory and never deliver stale completions to a
    /// replacement activation.
    ///
    /// ```
    /// use core::num::NonZeroUsize;
    /// use bombay::prelude::*;
    ///
    /// #[derive(Default)]
    /// struct HintTracker {
    ///     settled: Vec<u64>,
    /// }
    ///
    /// #[bombay::actor]
    /// impl HintTracker {
    ///     fn spawn_hint(&mut self, value: u64) -> ActorAnswer<Self> {
    ///         Answer::pipe(
    ///             NonZeroUsize::MIN,
    ///             async move { value * 2 },
    ///             |tracker: &mut Self, outcome| {
    ///                 if let Ok(doubled) = outcome {
    ///                     tracker.settled.push(doubled);
    ///                 }
    ///             },
    ///         )
    ///     }
    ///
    ///     fn settled(&self) -> Vec<u64> {
    ///         self.settled.clone()
    ///     }
    /// }
    ///
    /// # #[bombay::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let mut app = App::begin().open().await?;
    /// let tracker = app.actor(HintTracker::default()).await?;
    /// let app = app.ready().await?;
    /// tracker.spawn_hint(21).await?;
    /// while tracker.settled().await?.is_empty() {
    ///     bombay::yield_now().await;
    /// }
    /// assert_eq!(tracker.settled().await?, vec![42]);
    /// app.shutdown().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn pipe<Actor, Fut, Out, OnOutcome>(
        limit: NonZeroUsize,
        future: Fut,
        on_outcome: OnOutcome,
    ) -> ActorAnswer<Actor>
    where
        Actor: 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
        OnOutcome: FnOnce(&mut Actor, Result<Fut::Output, PipeRefusal>) -> Out + Send + 'static,
        Out: IntoMethodAnswer<Actor> + 'static,
    {
        ActorAnswer {
            staged: ActorAnswerKind::Single(Box::pin(Piped::new(
                PipeAdmission::Below(limit),
                future,
                on_outcome,
            ))),
        }
    }

    /// Pipe a step of the runtime's own: see [`PipeAdmission::Runtime`].
    #[cfg(feature = "remote")]
    pub(crate) fn pipe_runtime<Actor, Fut, Out, OnOutcome>(
        future: Fut,
        on_outcome: OnOutcome,
    ) -> ActorAnswer<Actor>
    where
        Actor: 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
        OnOutcome: FnOnce(&mut Actor, Result<Fut::Output, PipeRefusal>) -> Out + Send + 'static,
        Out: IntoMethodAnswer<Actor> + 'static,
    {
        ActorAnswer {
            staged: ActorAnswerKind::Single(Box::pin(Piped::new(
                PipeAdmission::Runtime,
                future,
                on_outcome,
            ))),
        }
    }
}

impl<Actor> ActorAnswer<Actor> {
    /// Chain a non-blocking bounded [`Answer::pipe`] step after this answer.
    pub fn pipe<Fut, Out, OnOutcome>(
        self,
        limit: NonZeroUsize,
        future: Fut,
        on_outcome: OnOutcome,
    ) -> Self
    where
        Actor: 'static,
        Fut: Future + Send + 'static,
        Fut::Output: Send + 'static,
        OnOutcome: FnOnce(&mut Actor, Result<Fut::Output, PipeRefusal>) -> Out + Send + 'static,
        Out: IntoMethodAnswer<Actor> + 'static,
    {
        self.and(Answer::pipe(limit, future, on_outcome))
    }

    /// Project a topic-pull answer onto `Outer`, keeping [`Answer::pipe`]
    /// steps non-blocking on `ActivationTasks` while notifying `mark_pull`
    /// whenever a continuation of that pull resumes.
    #[cfg(feature = "remote")]
    pub(crate) fn within_pull<Outer: 'static>(
        self,
        inner: fn(&mut Outer) -> &mut Actor,
        mark_pull: fn(&mut Outer),
    ) -> ActorAnswer<Outer>
    where
        Actor: 'static,
    {
        let staged = match self.staged {
            ActorAnswerKind::Deferred => ActorAnswerKind::Deferred,
            ActorAnswerKind::Independent(step) => match step.continuity() {
                Continuity::Terminal => ActorAnswerKind::Independent(step),
                Continuity::Piped | Continuity::Continuing => {
                    ActorAnswerKind::Single(Box::pin(WithinIndependentPull { step, mark_pull }))
                }
            },
            ActorAnswerKind::Single(step) => ActorAnswerKind::Single(Box::pin(WithinPull {
                step,
                inner,
                mark_pull,
            })),
            ActorAnswerKind::Batch(answers) => ActorAnswerKind::Batch(
                answers
                    .into_iter()
                    .map(|answer| answer.within_pull(inner, mark_pull))
                    .collect(),
            ),
        };
        ActorAnswer { staged }
    }
}

/// Run a piped step to its end, off the actor's turn.
async fn piped_continuation<Actor, StepActor>(
    mut ready: Erased<StepActor>,
    wrap: fn(Erased<StepActor>) -> ReadyStep<Actor>,
) -> ActorContinuation<Actor> {
    let outcome = publish_step(&mut ready).await;
    debug_assert!(matches!(outcome, PublishOutcome::ReadyToContinue));
    ActorContinuation {
        ready: wrap(ready),
        remaining: Vec::new(),
    }
}

async fn interpret_step<Responder, Actor, StepActor, Spaces, Parent, Bindings, Path, Services>(
    capabilities: &mut ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>,
    mut ready: Erased<StepActor>,
    wrap: fn(Erased<StepActor>) -> ReadyStep<Actor>,
    stack: &mut Vec<ActorAnswer<Actor>>,
) -> ControlFlow<()>
where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Responder::Event: InjectEvent<ActorContinuation<Actor>, Path> + Send + 'static,
    Actor: 'static,
    StepActor: 'static,
{
    if let Some(admission) = ready.pipe_admission() {
        let refused = match admission {
            PipeAdmission::Below(limit) => match capabilities.check_pipe_capacity(limit) {
                Ok(retired) => {
                    capabilities.record_spawned_pipe(async move {
                        tokio::select! {
                            biased;
                            () = retired => Ok(()),
                            resumed = piped_continuation(ready, wrap) => {
                                Err(Responder::Event::inject_at(resumed))
                            }
                        }
                    });
                    return ControlFlow::Continue(());
                }
                Err(refusal) => refusal,
            },
            #[cfg(feature = "remote")]
            PipeAdmission::Runtime => match capabilities.check_task_capacity() {
                Ok(()) => {
                    capabilities.record_spawned_step(async move {
                        Responder::Event::inject_at(piped_continuation(ready, wrap).await)
                    });
                    return ControlFlow::Continue(());
                }
                Err(refusal) => refusal,
            },
        };
        ready.as_mut().refuse_pipe(refused);
        let continuation = ActorContinuation {
            ready: wrap(ready),
            remaining: Vec::new(),
        };
        capabilities.stage_continuation(Responder::Event::inject_at(continuation));
        return ControlFlow::Continue(());
    }

    match publish_step(&mut ready).await {
        PublishOutcome::Published => ControlFlow::Continue(()),
        PublishOutcome::ReadyToContinue => {
            let continuation = ActorContinuation {
                ready: wrap(ready),
                remaining: core::mem::take(stack),
            };
            capabilities.stage_continuation(Responder::Event::inject_at(continuation));
            ControlFlow::Break(())
        }
    }
}

/// Interpret `answer` against `capabilities`, admitting [`Answer::pipe`] steps
/// onto `ActivationTasks` without pausing subsequent synchronous steps.
pub(super) async fn interpret_actor_answer<
    Responder,
    Actor,
    Spaces,
    Parent,
    Bindings,
    Path,
    Services,
>(
    capabilities: &mut ApplicationCapabilities<Responder, Spaces, Parent, Bindings, Services>,
    answer: ActorAnswer<Actor>,
) where
    Responder: Behavior<Protocol: Protocol<Addr = MailAddr>>,
    Responder::Event: InjectEvent<ActorContinuation<Actor>, Path> + Send + 'static,
    Actor: 'static,
{
    let mut stack = vec![answer];
    while let Some(next) = stack.pop() {
        let control = match next.staged {
            ActorAnswerKind::Deferred => ControlFlow::Continue(()),
            ActorAnswerKind::Single(ready) => {
                interpret_step::<_, _, _, _, _, _, Path, _>(
                    capabilities,
                    ready,
                    ReadyStep::OfActor,
                    &mut stack,
                )
                .await
            }
            ActorAnswerKind::Independent(ready) => {
                interpret_step::<_, _, _, _, _, _, Path, _>(
                    capabilities,
                    ready,
                    ReadyStep::Independent,
                    &mut stack,
                )
                .await
            }
            ActorAnswerKind::Batch(mut answers) => {
                while let Some(item) = answers.pop() {
                    stack.push(item);
                }
                ControlFlow::Continue(())
            }
        };
        if control.is_break() {
            return;
        }
    }
}
