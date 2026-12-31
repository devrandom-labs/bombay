//! Calls admitted at a bounded rate per partition, before they reach their actor.

use core::any::Any;
use core::hash::Hash;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, ActiveTurn, Behavior, BehaviorActed, BehaviorBase, EstablishedRecipient,
    InterpreterRequests, MessageProtocol, Never, NoBirths, Protocol, Recipient, User,
    delegate_transition,
};
use behavior_actors::StopOnShutdown;
use behavior_actors::routing::{
    DeliveryOutcomes, RateLimiter, RateLimiterMessage, RateLimiterOutcome, RatePolicy,
};
use tokio::time::Instant as TokioInstant;

use super::actor::{
    FlowCalls, LocalCallError, LocalClient, LocalTrySendError, MessageOf, ProtocolOf,
    RegisteredActor, closed,
};
use super::answer::{Answer, CallReply, SyncPublish};
use super::custody::NodeVitalSigns;
use super::inspect::ActorNodeKind;
use super::pool_job::settle_each;
use super::registration::{ActorRegistration, StartRegistration, Started, StartupRefusal};
use super::root::{Outermost, start_root_with_host};
use super::routed::{AttemptTarget, CallSubmission, RoutedSubmission, RoutedTarget};
use super::{Custody, actor_name};
use crate::address::MailAddr;
use crate::interface::exact_endpoint;
use crate::local::reply::{CallError, correlate};

/// Reads the flow of one call of `Actor`: its [`FlowCalls::flow`].
pub type FlowOf<Actor> = fn(&MessageOf<Actor>) -> <Actor as FlowCalls>::Flow;

/// A registration whose calls are admitted at a bounded rate per partition.
///
/// Built by [`RegisteredActor::rate_limited`] and the `rate_limited` of
/// [`Supervised`](crate::Supervised), [`Pooled`](crate::Pooled) and
/// [`KeyedPooled`](crate::KeyedPooled), which partition calls by their
/// [`FlowCalls::flow`]: a tenant, a peer, a user. Each partition has a budget
/// of its own. The `rate_limited_by` beside each of them takes the partition
/// function itself.
///
/// A call over its partition's rate fails at once with
/// [`LocalCallError::Throttled`], and a call that names one partition more
/// than the policy tracks fails with
/// [`LocalCallError::RatePartitionsExhausted`]. Both are overloads and prove
/// that the method never ran.
///
/// An attempt through [`calls::try_tell`](crate::calls::try_tell) or
/// [`LocalClient::try_send`] does not wait for the limiter's decision, so a
/// throttled attempt is not reported. An attempt within its rate reaches the
/// actor's mailbox: the limiter waits for room there, and refuses attempts with
/// [`LocalTrySendError::Full`] while its own mailbox is full.
///
/// The limiter is one actor in front of the registered one. A shutdown report
/// lists both.
#[derive(Clone, Debug)]
pub struct RateLimited<Target, Select> {
    target: Target,
    policy: RatePolicy,
    partition: Select,
}

/// The parts of a [`RateLimited`] registration.
pub(crate) struct RateLimit<Target, Select> {
    pub(crate) target: Target,
    pub(crate) policy: RatePolicy,
    pub(crate) partition: Select,
}

impl<Target, Select> RateLimited<Target, Select> {
    pub(crate) const fn new(target: Target, policy: RatePolicy, partition: Select) -> Self {
        Self {
            target,
            policy,
            partition,
        }
    }

    pub(crate) const fn target(&self) -> &Target {
        &self.target
    }

    pub(crate) fn into_parts(self) -> RateLimit<Target, Select> {
        let Self {
            target,
            policy,
            partition,
        } = self;
        RateLimit {
            target,
            policy,
            partition,
        }
    }
}

/// What the limiter admits or refuses.
enum GateRequest<Call, Target> {
    /// The call of a caller that waits for the decision and submits its own
    /// call: the limiter gives an admitted one back.
    Ask {
        submission: CallSubmission<Call>,
        reply: CallReply<GateAnswer<Call>>,
    },
    /// The call of a caller that does not wait: the limiter submits it.
    Forward {
        submission: CallSubmission<Call>,
        target: Target,
    },
}

/// What a caller that waited for the limiter learns, unless it was refused.
enum GateAnswer<Call> {
    /// The call, admitted: its caller submits it.
    Admitted(CallSubmission<Call>),
    /// The partition function panicked on the call, which the limiter dropped.
    PartitionPanicked(Box<dyn Any + Send>),
}

impl<Call, Target> GateRequest<Call, Target> {
    const fn call(&self) -> &Call {
        match self {
            Self::Ask { submission, .. } | Self::Forward { submission, .. } => &submission.call,
        }
    }

    fn refuse(self, error: LocalCallError) {
        // The refusal is published before the call drops and declines its own
        // reply.
        match self {
            Self::Ask {
                submission,
                mut reply,
            } => {
                reply.refuse(error);
                drop(submission);
            }
            Self::Forward { submission, .. } => {
                let CallSubmission { call, refusal, .. } = submission;
                refusal.respond(error).publish();
                drop(call);
            }
        }
    }
}

/// One request, stamped with when its caller made it.
pub(crate) struct GateCall<Call, Target> {
    at: Instant,
    request: GateRequest<Call, Target>,
}

impl<Call, Target> GateCall<Call, Target> {
    fn now(request: GateRequest<Call, Target>) -> Self {
        Self {
            at: TokioInstant::now().into_std(),
            request,
        }
    }
}

type AdmittedRoute<Call, Target> = Recipient<MessageProtocol<MailAddr, GateRequest<Call, Target>>>;
type VerdictRoute<Call, Target> =
    Recipient<MessageProtocol<MailAddr, RateLimiterOutcome<GateRequest<Call, Target>>>>;
type Limiter<Part, Call, Target> = RateLimiter<
    MailAddr,
    Part,
    GateRequest<Call, Target>,
    AdmittedRoute<Call, Target>,
    VerdictRoute<Call, Target>,
>;
type GateProtocol<Call, Target> = MessageProtocol<MailAddr, GateCall<Call, Target>>;

/// The actor in front of a rate-limited one: it names each call's partition,
/// folds the upstream limiter and answers each request with its decision.
///
/// The partition function lives here and not in the clients, so a client's type
/// does not depend on it.
struct RateGate<Part, Call, Target, Select>
where
    Part: Clone + Eq + Hash,
{
    limiter: Limiter<Part, Call, Target>,
    partition: Select,
}

impl<Part, Call, Target, Select> BehaviorBase for RateGate<Part, Call, Target, Select>
where
    Part: Clone + Eq + Hash,
{
    type Base = Self;

    fn base(&self) -> &Self {
        self
    }
}

impl<Part, Call, Target, Select> Behavior for RateGate<Part, Call, Target, Select>
where
    Part: Clone + Eq + Hash + Send + 'static,
    Call: Send + 'static,
    Target: RoutedTarget<Call>,
    Select: Fn(&Call) -> Part + Send + Sync + 'static,
{
    type Protocol = GateProtocol<Call, Target>;
    type Event = User<MailAddr, GateCall<Call, Target>>;
    type Sends = InterpreterRequests<Answer>;
    type Ph = Never;
    type Error = Never;
    type Birth = NoBirths;

    fn transition(&mut self, _: ActiveTurn, event: Self::Event) -> BehaviorActed<Self> {
        let GateCall { at, request } = event.message;
        // The limiter serves every caller, so a partition function that panics
        // on one call must not end it.
        let named = catch_unwind(AssertUnwindSafe(|| (self.partition)(request.call())));
        let partition = match named {
            Ok(partition) => partition,
            Err(panic) => {
                return Ok(Actions::send(InterpreterRequests::one(Answer::publishing(
                    UnpartitionedRequest { request, panic },
                ))));
            }
        };
        // Neither recipient is ever delivered to: the turn publishes both
        // lanes itself.
        let acquire = RateLimiterMessage::Acquire {
            partition,
            at,
            value: request,
            to: Recipient::global(MailAddr::APPLICATION_ROOT),
            reply_to: Recipient::global(MailAddr::APPLICATION_ROOT),
        };
        let DeliveryOutcomes {
            deliveries,
            outcomes,
        } = delegate_transition(&mut self.limiter, User::new(event.from, acquire))?.sends;
        let refused = outcomes.into_iter().filter_map(|outcome| {
            let (request, error) = match outcome.message {
                RateLimiterOutcome::Admitted => return None,
                RateLimiterOutcome::Throttled { value, retry_after } => {
                    (value, LocalCallError::Throttled { retry_after })
                }
                RateLimiterOutcome::PartitionsExhausted { value } => {
                    (value, LocalCallError::RatePartitionsExhausted)
                }
            };
            Some(Answer::publishing(RefusedRequest { request, error }))
        });
        let admitted = deliveries
            .into_iter()
            .map(|delivery| admitted_request(delivery.message));
        Ok(Actions::send(InterpreterRequests::new(
            admitted.chain(refused).collect(),
        )))
    }
}

/// One request the partition function panicked on, answered outside the
/// transition.
struct UnpartitionedRequest<Call, Target> {
    request: GateRequest<Call, Target>,
    panic: Box<dyn Any + Send>,
}

impl<Call: Send + 'static, Target: Send> SyncPublish for UnpartitionedRequest<Call, Target> {
    fn publish(self) {
        match self.request {
            GateRequest::Ask {
                submission,
                mut reply,
            } => {
                reply.publish_now(GateAnswer::PartitionPanicked(self.panic));
                drop(submission);
            }
            // Nobody waits for an attempt: its dropped call declines its reply.
            GateRequest::Forward { submission, .. } => drop(submission),
        }
    }
}

/// Answer or submit one admitted request outside the transition.
fn admitted_request<Call, Target>(request: GateRequest<Call, Target>) -> Answer
where
    Call: Send + 'static,
    Target: RoutedTarget<Call>,
{
    match request {
        GateRequest::Ask { submission, reply } => reply.respond(GateAnswer::Admitted(submission)),
        // The caller was told that its attempt was taken, so the limiter waits
        // for room. Its own mailbox fills meanwhile and refuses later attempts.
        GateRequest::Forward { submission, target } => Answer::effect(async move {
            drop(target.submit(submission).await);
        }),
    }
}

/// One request over its partition's rate, answered outside the transition.
struct RefusedRequest<Call, Target> {
    request: GateRequest<Call, Target>,
    error: LocalCallError,
}

impl<Call: Send + 'static, Target: Send> SyncPublish for RefusedRequest<Call, Target> {
    fn publish(self) {
        self.request.refuse(self.error);
    }
}

/// Reaches one started limiter, which decides which calls reach `Target`.
pub(crate) struct RateRoute<Call, Target> {
    limiter: EstablishedRecipient<GateProtocol<Call, Target>>,
}

impl<Call, Target> Clone for RateRoute<Call, Target> {
    fn clone(&self) -> Self {
        Self {
            limiter: self.limiter.clone(),
        }
    }
}

impl<Call, Target> RateRoute<Call, Target>
where
    Call: Send + 'static,
    Target: RoutedTarget<Call>,
{
    /// Start the limiter in front of the started actor `A`.
    pub(crate) async fn start<A, Part, Select>(
        policy: RatePolicy,
        partition: Select,
        custody: &mut Custody,
    ) -> Result<Self, StartupRefusal>
    where
        A: RegisteredActor,
        Part: Clone + Eq + Hash + Send + 'static,
        Select: Fn(&Call) -> Part + Send + Sync + 'static,
    {
        let gate = RateGate::<Part, Call, Target, Select> {
            limiter: RateLimiter::new(policy),
            partition,
        };
        let host = custody.host().with_lanes(A::MAILBOX_LANES);
        let root = start_root_with_host::<_, _, Outermost>(
            actor_name::<RateLimited<A, Select>>(),
            StopOnShutdown::new(gate),
            Arc::clone(&host.spaces),
            |unread| {
                settle_each(unread.drain(..), |call| {
                    call.message.request.refuse(LocalCallError::Unread);
                });
            },
            &host,
        )
        .await
        .map_err(|refusal| refusal.of(actor_name::<A>()))?;
        let limiter = root.endpoint.established_recipient();
        custody.track(
            root.running
                .reported_as(NodeVitalSigns::Plain(ActorNodeKind::RateLimiter)),
        );
        Ok(Self { limiter })
    }

    /// Wait for the decision on `submission`, which comes back once admitted.
    pub(crate) async fn admit(
        &self,
        submission: CallSubmission<Call>,
    ) -> Result<CallSubmission<Call>, LocalCallError> {
        let (origin, priority) = (submission.origin, submission.priority);
        let (reply, decided) = correlate();
        let asked = GateCall::now(GateRequest::Ask {
            submission,
            reply: CallReply::from(reply),
        });
        exact_endpoint(&self.limiter)
            .send_at(priority, origin, asked)
            .await
            .map_err(closed)?;
        match decided.answer::<Never>().await {
            Ok(Ok(GateAnswer::Admitted(submission))) => Ok(submission),
            // The caller's own partition function panicked on the caller's own
            // call, so the panic is the caller's.
            Ok(Ok(GateAnswer::PartitionPanicked(panic))) => resume_unwind(panic),
            Ok(Err(refused)) => Err(refused),
            // The limiter ended without deciding, so the call reached no actor.
            Err(CallError::Declined) => Err(LocalCallError::Closed),
            Err(CallError::Refused(never)) => match never {},
            Err(CallError::Uncertain(never)) => match never {},
        }
    }

    /// Hand over `submission` for `target` without waiting, or return it.
    fn forward(
        &self,
        submission: CallSubmission<Call>,
        target: Target,
    ) -> Result<(), LocalTrySendError<Call>> {
        let (origin, priority) = (submission.origin, submission.priority);
        exact_endpoint(&self.limiter)
            .try_send_at(
                priority,
                origin,
                GateCall::now(GateRequest::Forward { submission, target }),
            )
            .map_err(|refused| LocalTrySendError::from(refused).map_message(submitted_call))
    }
}

/// The call of a request the limiter's mailbox gave back.
fn submitted_call<Call, Target>(returned: GateCall<Call, Target>) -> Call {
    match returned.request {
        GateRequest::Ask { submission, .. } | GateRequest::Forward { submission, .. } => {
            submission.call
        }
    }
}

/// Reaches `Target` through its limiter.
pub(crate) struct Gated<Call, Target> {
    limiter: RateRoute<Call, Target>,
    target: Target,
}

impl<Call, Target> Gated<Call, Target> {
    pub(crate) const fn new(limiter: RateRoute<Call, Target>, target: Target) -> Self {
        Self { limiter, target }
    }

    pub(crate) const fn limiter(&self) -> &RateRoute<Call, Target> {
        &self.limiter
    }

    pub(crate) const fn target(&self) -> &Target {
        &self.target
    }
}

impl<Call, Target> AttemptTarget<Call> for Gated<Call, Target>
where
    Call: Send + 'static,
    Target: RoutedTarget<Call> + Clone,
{
    fn try_submit(&self, submission: CallSubmission<Call>) -> Result<(), LocalTrySendError<Call>> {
        self.limiter.forward(submission, self.target.clone())
    }
}

impl<Call, Target> RoutedTarget<Call> for Gated<Call, Target>
where
    Call: Send + 'static,
    Target: RoutedTarget<Call> + Clone,
{
    fn submit(&self, submission: CallSubmission<Call>) -> RoutedSubmission<'_> {
        Box::pin(async move {
            let admitted = self.limiter.admit(submission).await?;
            self.target.submit(admitted).await
        })
    }
}

impl<Target, Part, Select> ActorRegistration for RateLimited<Target, Select>
where
    Target: StartRegistration,
    ProtocolOf<Target::Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Part: Clone + Eq + Hash + Send + 'static,
    Select: Fn(&MessageOf<Target::Actor>) -> Part + Send + Sync + 'static,
{
    type Actor = Target::Actor;
}

impl<Target, Part, Select> StartRegistration for RateLimited<Target, Select>
where
    Target: StartRegistration,
    ProtocolOf<Target::Actor>: Protocol<Addr = MailAddr, Msg: Send + 'static>,
    Part: Clone + Eq + Hash + Send + 'static,
    Select: Fn(&MessageOf<Target::Actor>) -> Part + Send + Sync + 'static,
{
    fn check(&self) -> Result<(), StartupRefusal> {
        self.target.check()
    }

    async fn start(self, custody: &mut Custody) -> Result<Started<Target::Actor>, StartupRefusal> {
        let RateLimit {
            target,
            policy,
            partition,
        } = self.into_parts();
        let Started {
            client,
            termination,
        } = target.start(custody).await?;
        let actor: LocalClient<Target::Actor> = client.as_ref().clone();
        let limiter = RateRoute::start::<Target::Actor, _, _>(policy, partition, custody).await?;
        let client = LocalClient::<Target::Actor>::limited(
            Gated::new(limiter, actor),
            custody.host().allocations.clone(),
        );
        Ok(Started {
            client: client.into(),
            termination,
        })
    }
}

#[cfg(test)]
#[path = "../../tests/application_whitebox/rate_limited.rs"]
mod tests;
