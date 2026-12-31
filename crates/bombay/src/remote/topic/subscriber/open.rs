//! Opening a [`TopicSubscriber`] and the watchdog that undeclares it.

use core::convert::Infallible;
use core::error::Error;
use core::future::{IntoFuture as _, pending};
use core::marker::PhantomData;
use core::time::Duration;
use std::sync::{Arc, Weak};

use tokio::sync::{mpsc, oneshot};
use tokio::time::MissedTickBehavior;
use zenoh::pubsub::Subscriber;
use zenoh::sample::Sample;

use super::super::super::ingress::Charged;
use super::super::super::key::QueryKey;
use super::super::super::mesh::{Mesh, MeshCloseError, MeshIdentity};
use super::super::subscriber_ingress::{TopicIngressShared, admit_filtered_sample};
use super::super::{
    RejectedTopicTask, TopicRegistrationError, TopicRevocationTarget, TopicTaskOwner,
    bounded_deadline, build_topic_authority_request, join_topic_entry,
};
use super::{NoCheckpoint, SubscribedRoute, TopicSubscribeError, TopicSubscriber};
use crate::address::MailAddr;
use crate::domain::wire::topic as wire_topic;
use crate::observe::Observation;
use crate::ports::topic::{
    AuthorizationRefusal, ScopedActorId, SequenceExhausted, SubscriberOverflowPolicy,
    TopicCheckpoint, TopicCheckpointError, TopicCheckpointPort, TopicCheckpointRevisionState,
    TopicCheckpointScope, TopicContract, TopicIngressState, TopicName, TopicOperation,
    TopicProvenanceTracker, TopicSubscriberConfig,
};
use crate::termination::Termination;

struct SubscriberWatchdogContext {
    route: SubscribedRoute,
    actor: ScopedActorId,
    owner_termination: Observation<Termination<MailAddr>>,
    shared: Arc<TopicIngressShared>,
    recheck_interval: Option<Duration>,
}

fn evaluate_watchdog_tick<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    context: &SubscriberWatchdogContext,
) -> Option<TopicIngressState> {
    let Some(mesh) = mesh.upgrade() else {
        return Some(TopicIngressState::Closed);
    };
    if !mesh.assurance_matches() {
        return Some(TopicIngressState::Revoked(AuthorizationRefusal::Assurance));
    }
    let request = build_topic_authority_request(
        &mesh,
        &context.route.topic,
        context.route.contract,
        TopicOperation::Subscribe,
        &context.actor,
    );
    if let Err(refusal) = mesh.identity_ref().authorize_topic(&request) {
        return Some(TopicIngressState::Revoked(refusal));
    }
    if mesh
        .identity_ref()
        .authorize_topic_subscribe(mesh.caller_ref(), &context.route.topic)
        .is_err()
    {
        return Some(TopicIngressState::Revoked(AuthorizationRefusal::Hosting));
    }
    None
}

async fn next_recheck_tick(ticker: &mut Option<tokio::time::Interval>) {
    match ticker {
        Some(interval) => {
            let _tick = interval.tick().await;
        }
        None => core::future::pending::<()>().await,
    }
}

/// Buffer the samples that pass every check, for as long as the subscription lasts. Without
/// `unscreened` samples the buffer takes them as they arrive.
async fn screen_samples<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    context: &SubscriberWatchdogContext,
    unscreened: Option<mpsc::Receiver<Charged<Sample>>>,
) -> Infallible {
    if let Some(mut unscreened) = unscreened {
        while let Some(charged) = unscreened.recv().await {
            let Some(mesh) = mesh.upgrade() else {
                break;
            };
            // Receiving it checks it again: its authority may lapse while it is buffered.
            if mesh
                .verify_topic_sample(&context.route, &charged.original)
                .await
                .is_some()
            {
                context.shared.admit_screened(charged);
            }
        }
    }
    pending().await
}

async fn run_subscriber_watchdog<Id: MeshIdentity>(
    mesh: Weak<Mesh<Id>>,
    subscriber: Subscriber<()>,
    context: SubscriberWatchdogContext,
    unscreened: Option<mpsc::Receiver<Charged<Sample>>>,
    stop: oneshot::Receiver<()>,
) -> Result<(), MeshCloseError> {
    let terminal_reason = tokio::select! {
        reason = subscription_end(&mesh, &context, stop) => reason,
        never = screen_samples(&mesh, &context, unscreened) => match never {},
    };
    let _ended = context.shared.latch_terminal(terminal_reason);
    subscriber
        .undeclare()
        .await
        .map_err(MeshCloseError::Withdraw)
}

/// Wait until the subscription has to end, and say why.
async fn subscription_end<Id: MeshIdentity>(
    mesh: &Weak<Mesh<Id>>,
    context: &SubscriberWatchdogContext,
    mut stop: oneshot::Receiver<()>,
) -> TopicIngressState {
    let owner_retired = context.owner_termination.clone().into_future();
    tokio::pin!(owner_retired);
    let mut ticker = context.recheck_interval.map(|duration| {
        let mut interval = tokio::time::interval_at(bounded_deadline(duration), duration);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        interval
    });
    loop {
        if context.owner_termination.try_get().is_some() {
            break TopicIngressState::OwnerRetired;
        }
        let terminal_wait = context.shared.terminal_notify.notified();
        tokio::pin!(terminal_wait);
        terminal_wait.as_mut().enable();
        let current_state = {
            let ingress = context.shared.ingress.lock();
            ingress.state()
        };
        if current_state != TopicIngressState::Active {
            break current_state;
        }
        tokio::select! {
            _stopped = &mut stop => break TopicIngressState::Closed,
            _retired = &mut owner_retired => break TopicIngressState::OwnerRetired,
            () = &mut terminal_wait => {}
            () = next_recheck_tick(&mut ticker) => {
                if let Some(reason) = evaluate_watchdog_tick(mesh, context) {
                    break reason;
                }
            }
        }
    }
}

pub(crate) struct TopicSubscriberOpenRequest {
    pub(crate) topic: TopicName,
    pub(crate) config: TopicSubscriberConfig,
    pub(crate) actor: ScopedActorId,
    pub(crate) owner_termination: Observation<Termination<MailAddr>>,
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Open one authorized, actor-scoped [`TopicContract::Ephemeral`] subscriber.
    pub(crate) async fn open_ephemeral_topic_subscriber<Payload>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
    ) -> Result<TopicSubscriber<Payload, Id, NoCheckpoint>, TopicSubscribeError<Id::Error>> {
        self.open_topic_subscriber_inner(request, TopicContract::Ephemeral, None, Vec::new())
            .await
    }

    /// Open one authorized, actor-scoped [`TopicContract::ReplayableHistory`]
    /// subscriber seeded from `checkpoints` before Zenoh declaration.
    pub(crate) async fn open_replayable_topic_subscriber<Payload, C: TopicCheckpointPort>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
        checkpoints: Arc<C>,
    ) -> Result<TopicSubscriber<Payload, Id, C>, TopicSubscribeError<Id::Error, C::Error>> {
        let initial_checkpoints = self.load_topic_checkpoints(&request, &*checkpoints).await?;
        self.open_topic_subscriber_inner(
            request,
            TopicContract::ReplayableHistory,
            Some(checkpoints),
            initial_checkpoints,
        )
        .await
    }

    /// The stored checkpoints the replayable subscription `request`
    /// describes resumes from, once the identity lets it subscribe.
    pub(super) async fn load_topic_checkpoints<C: TopicCheckpointPort>(
        &self,
        request: &TopicSubscriberOpenRequest,
        checkpoints: &C,
    ) -> Result<Vec<TopicCheckpoint>, TopicSubscribeError<Id::Error, C::Error>> {
        let _route_key =
            self.validate_subscriber_open(request, TopicContract::ReplayableHistory)?;
        let identity = self.identity_ref();
        let scope = TopicCheckpointScope {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            subscriber: &request.actor,
            topic: &request.topic,
        };
        checkpoints
            .load_topic(scope, request.config.provenance().max_tracked_publishers)
            .await
            .map_err(TopicSubscribeError::CheckpointLoad)
    }

    pub(super) async fn open_topic_subscriber_inner<Payload, Checkpoints, CheckpointError>(
        self: &Arc<Self>,
        request: TopicSubscriberOpenRequest,
        contract: TopicContract,
        checkpoints: Option<Arc<Checkpoints>>,
        initial_checkpoints: Vec<TopicCheckpoint>,
    ) -> Result<
        TopicSubscriber<Payload, Id, Checkpoints>,
        TopicSubscribeError<Id::Error, CheckpointError>,
    >
    where
        CheckpointError: Error + Send + Sync + 'static,
    {
        let route_key = self.validate_subscriber_open(&request, contract)?;
        let identity = self.identity_ref();
        let scope = TopicCheckpointScope {
            deployment: identity.deployment(),
            tenant: identity.tenant(),
            subscriber: &request.actor,
            topic: &request.topic,
        };
        let tracker = seed_initial_tracker(&request.config, scope, initial_checkpoints)?;
        let shared = Arc::new(TopicIngressShared::new(
            request.config.capacity(),
            request.config.overflow_policy(),
        ));
        // Only here does an overflow end the subscription, which no forged sample may do.
        let unscreened = (request.config.overflow_policy()
            == SubscriberOverflowPolicy::FailSubscription)
            .then(|| shared.screen());
        let subscriber = self
            .declare_topic_subscriber(route_key, Arc::clone(&shared))
            .await?;

        let auth_request = build_topic_authority_request(
            self,
            &request.topic,
            contract,
            TopicOperation::Subscribe,
            &request.actor,
        );
        let (stop, stopped) = oneshot::channel();
        let watchdog_context = SubscriberWatchdogContext {
            route: SubscribedRoute {
                topic: request.topic.clone(),
                contract,
                schema_version: request.config.schema_version(),
            },
            actor: request.actor.clone(),
            owner_termination: request.owner_termination.clone(),
            shared: Arc::clone(&shared),
            recheck_interval: request.config.authority_recheck_interval(),
        };
        let task = tokio::spawn(run_subscriber_watchdog(
            Arc::downgrade(self),
            subscriber,
            watchdog_context,
            unscreened,
            stopped,
        ));
        let owner = TopicTaskOwner {
            authority: auth_request,
            target: TopicRevocationTarget::Subscriber(Arc::clone(&shared)),
        };
        let registration_id =
            match self.register_topic_task(&request.owner_termination, owner, stop, task) {
                Ok(id) => id,
                Err(RejectedTopicTask { reason, entry }) => {
                    let _ended = shared.latch_terminal(match reason {
                        TopicRegistrationError::MeshClosed => TopicIngressState::Closed,
                        TopicRegistrationError::OwnerRetired => TopicIngressState::OwnerRetired,
                        TopicRegistrationError::Revoked(refusal) => {
                            TopicIngressState::Revoked(refusal)
                        }
                    });
                    drop(join_topic_entry(*entry).await);
                    return Err(reason.into());
                }
            };
        Ok(TopicSubscriber {
            mesh: Arc::clone(self),
            registration_id: Some(registration_id),
            topic: request.topic,
            contract,
            schema_version: request.config.schema_version(),
            actor: request.actor,
            owner_termination: request.owner_termination,
            shared,
            tracker,
            checkpoints,
            checkpoint_commit_within: request.config.checkpoint_commit_within(),
            _payload: PhantomData,
        })
    }

    /// Refuse what the identity does not let `request` subscribe to; the
    /// route key the subscription declares otherwise.
    pub(crate) fn validate_subscriber_open<CheckpointError: Error + Send + Sync + 'static>(
        &self,
        request: &TopicSubscriberOpenRequest,
        contract: TopicContract,
    ) -> Result<QueryKey, TopicSubscribeError<Id::Error, CheckpointError>> {
        if request.owner_termination.try_get().is_some() {
            return Err(TopicSubscribeError::OwnerRetired);
        }
        if self.is_topics_closed() {
            return Err(TopicSubscribeError::MeshClosed);
        }
        if !self.assurance_matches() {
            return Err(TopicSubscribeError::Assurance);
        }
        let identity = self.identity_ref();
        let route_key =
            wire_topic::topic_key(identity.deployment(), identity.tenant(), &request.topic)
                .map_err(TopicSubscribeError::InvalidKey)?;
        let auth_request = build_topic_authority_request(
            self,
            &request.topic,
            contract,
            TopicOperation::Subscribe,
            &request.actor,
        );
        identity
            .authorize_topic(&auth_request)
            .map_err(TopicSubscribeError::Revoked)?;
        identity
            .authorize_topic_subscribe(self.caller_ref(), &request.topic)
            .map_err(|_denial| TopicSubscribeError::Revoked(AuthorizationRefusal::Hosting))?;
        self.check_topic_subscriber_floor(&auth_request)?;
        Ok(route_key)
    }

    async fn declare_topic_subscriber<CheckpointError: Error + Send + Sync + 'static>(
        &self,
        route_key: QueryKey,
        shared: Arc<TopicIngressShared>,
    ) -> Result<Subscriber<()>, TopicSubscribeError<Id::Error, CheckpointError>> {
        let expected_route_key: Arc<str> = Arc::from(route_key.as_str());
        let limits = *self.limits_ref();
        self.session_ref()
            .native()
            .declare_subscriber(String::from(route_key))
            .callback(move |sample| {
                admit_filtered_sample(&shared, sample, expected_route_key.as_ref(), &limits);
            })
            .await
            .map_err(TopicSubscribeError::Declaration)
    }
}

impl<ProviderError, CheckpointError> From<TopicRegistrationError>
    for TopicSubscribeError<ProviderError, CheckpointError>
where
    ProviderError: Error + 'static,
    CheckpointError: Error + Send + Sync + 'static,
{
    fn from(refused: TopicRegistrationError) -> Self {
        match refused {
            TopicRegistrationError::MeshClosed => Self::MeshClosed,
            TopicRegistrationError::OwnerRetired => Self::OwnerRetired,
            TopicRegistrationError::Revoked(refusal) => Self::Revoked(refusal),
        }
    }
}

fn seed_initial_tracker<ProviderError, CheckpointError>(
    config: &TopicSubscriberConfig,
    scope: TopicCheckpointScope<'_>,
    initial_checkpoints: Vec<TopicCheckpoint>,
) -> Result<TopicProvenanceTracker, TopicSubscribeError<ProviderError, CheckpointError>>
where
    ProviderError: Error + 'static,
    CheckpointError: Error + Send + Sync + 'static,
{
    let mut tracker = TopicProvenanceTracker::new(config.provenance());
    for checkpoint in initial_checkpoints {
        if !scope.matches(&checkpoint.key) {
            return Err(TopicSubscribeError::CheckpointLoad(
                TopicCheckpointError::Regression,
            ));
        }
        tracker
            .seed_checkpoint(
                checkpoint.key.publisher,
                checkpoint.epoch,
                checkpoint.publisher_runtime,
                checkpoint.last_sequence,
                TopicCheckpointRevisionState::Known(checkpoint.revision),
            )
            .map_err(|SequenceExhausted| {
                TopicSubscribeError::CheckpointLoad(TopicCheckpointError::Regression)
            })?;
    }
    Ok(tracker)
}
