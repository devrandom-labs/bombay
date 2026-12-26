//! One topic subscription pulled under demand credit by a Layer 2b
//! `StreamSubscription` (`B6`, `TOPIC-01..05`).

use core::convert::Infallible;
use core::fmt;
use core::mem;
use core::num::NonZeroUsize;
use std::sync::Arc;

use serde::de::DeserializeOwned;

use super::super::super::mesh::{Mesh, MeshIdentity};
use super::healing::{GapHealing, ResumePoint};
use super::{
    TopicHealingLimits, TopicRecv, TopicSubscribeError, TopicSubscriber, TopicSubscriberOpenRequest,
};
use crate::ports::stream::{StreamSource, StreamStep};
use crate::ports::topic::{
    TopicCheckpoint, TopicCheckpointAdvance, TopicCheckpointError, TopicCheckpointExpectation,
    TopicCheckpointKey, TopicCheckpointPort, TopicCheckpointScope, TopicContract,
};

/// No checkpoint store: the port of a subscription that keeps no place.
///
/// `Infallible` has no value, so no method here ever runs.
#[expect(
    clippy::unused_async_trait_impl,
    reason = "an uninhabited receiver has nothing to await"
)]
impl TopicCheckpointPort for Infallible {
    type Error = Self;

    async fn load_topic<'a>(
        &'a self,
        _scope: TopicCheckpointScope<'a>,
        _limit: NonZeroUsize,
    ) -> Result<Vec<TopicCheckpoint>, TopicCheckpointError<Self>> {
        match *self {}
    }

    async fn load<'a>(
        &'a self,
        _key: &'a TopicCheckpointKey,
    ) -> Result<Option<TopicCheckpoint>, TopicCheckpointError<Self>> {
        match *self {}
    }

    async fn commit(
        &self,
        _expected: TopicCheckpointExpectation,
        _advance: TopicCheckpointAdvance,
    ) -> Result<TopicCheckpoint, TopicCheckpointError<Self>> {
        match *self {}
    }
}

enum Subscription<Payload, Id: MeshIdentity, Checkpoints> {
    Unopened(Box<TopicSubscriberOpenRequest>),
    Open(Box<TopicSubscriber<Payload, Id, Checkpoints>>),
    Ended,
}

/// One topic subscription as a credit-paced
/// [`StreamSource`]: each unit of demand credit pulls one
/// [`TopicRecv`].
///
/// The subscription opens on the first pull, so a supervisor that rebuilds
/// its actor reopens it. A [`TopicContract::ReplayableHistory`] subscription
/// resumes from its stored checkpoints: it first asks each checkpointed
/// publisher for what that publisher sent since, and then closes each
/// publisher's sequence gap from that publisher's replay buffer before
/// delivering past it, all within its [`TopicHealingLimits`]. The pull after
/// the subscription ended, or failed to open, completes the stream.
pub struct TopicPullSource<Payload, Id: MeshIdentity, Checkpoints = Infallible> {
    mesh: Arc<Mesh<Id>>,
    checkpoints: Option<Arc<Checkpoints>>,
    subscription: Subscription<Payload, Id, Checkpoints>,
    healing: Box<GapHealing<Payload>>,
}

impl<Payload, Id: MeshIdentity, Checkpoints> TopicPullSource<Payload, Id, Checkpoints> {
    /// A source that subscribes as `request` describes on its first pull:
    /// replayable from `checkpoints` when there are any, ephemeral otherwise.
    pub(crate) fn new(
        mesh: Arc<Mesh<Id>>,
        request: TopicSubscriberOpenRequest,
        checkpoints: Option<Arc<Checkpoints>>,
        limits: TopicHealingLimits,
    ) -> Self {
        Self {
            mesh,
            checkpoints,
            subscription: Subscription::Unopened(Box::new(request)),
            healing: Box::new(GapHealing::new(limits)),
        }
    }
}

impl<Payload, Id: MeshIdentity, Checkpoints> fmt::Debug
    for TopicPullSource<Payload, Id, Checkpoints>
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TopicPullSource")
            .finish_non_exhaustive()
    }
}

/// Subscribe as `request` describes: replayable from `checkpoints` when
/// there are any, with `healing` catching up from each one stored, and
/// ephemeral otherwise.
async fn open<Payload, Id, Checkpoints>(
    mesh: Arc<Mesh<Id>>,
    checkpoints: Option<Arc<Checkpoints>>,
    request: TopicSubscriberOpenRequest,
    healing: &mut GapHealing<Payload>,
) -> Result<
    TopicSubscriber<Payload, Id, Checkpoints>,
    TopicSubscribeError<Id::Error, Checkpoints::Error>,
>
where
    Id: MeshIdentity,
    Checkpoints: TopicCheckpointPort,
{
    match checkpoints {
        Some(checkpoints) => {
            let stored = mesh.load_topic_checkpoints(&request, &*checkpoints).await?;
            healing.resume(
                stored.iter().map(ResumePoint::after),
                request.config.provenance().max_tracked_publishers,
            );
            mesh.open_topic_subscriber_inner(
                request,
                TopicContract::ReplayableHistory,
                Some(checkpoints),
                stored,
            )
            .await
        }
        None => {
            mesh.open_topic_subscriber_inner(request, TopicContract::Ephemeral, None, Vec::new())
                .await
        }
    }
}

impl<Payload, Id, Checkpoints> StreamSource for TopicPullSource<Payload, Id, Checkpoints>
where
    Payload: DeserializeOwned + Send + 'static,
    Id: MeshIdentity,
    Checkpoints: TopicCheckpointPort,
{
    type Item = Result<
        TopicRecv<Payload, Checkpoints::Error>,
        TopicSubscribeError<Id::Error, Checkpoints::Error>,
    >;
    type Error = Infallible;

    async fn next_step(&mut self) -> StreamStep<Self::Item, Infallible> {
        match mem::replace(&mut self.subscription, Subscription::Ended) {
            Subscription::Unopened(request) => {
                let opening = Box::pin(open(
                    Arc::clone(&self.mesh),
                    self.checkpoints.clone(),
                    *request,
                    &mut self.healing,
                ));
                match opening.await {
                    Ok(subscriber) => {
                        self.subscription = Subscription::Open(Box::new(subscriber));
                        self.pull().await
                    }
                    Err(refused) => StreamStep::Item(Err(refused)),
                }
            }
            open @ Subscription::Open(_) => {
                self.subscription = open;
                self.pull().await
            }
            Subscription::Ended => StreamStep::Completed,
        }
    }
}

impl<Payload, Id, Checkpoints> TopicPullSource<Payload, Id, Checkpoints>
where
    Payload: DeserializeOwned + Send + 'static,
    Id: MeshIdentity,
    Checkpoints: TopicCheckpointPort,
{
    async fn pull(
        &mut self,
    ) -> StreamStep<<Self as StreamSource>::Item, <Self as StreamSource>::Error> {
        let Subscription::Open(subscriber) = &mut self.subscription else {
            return StreamStep::Completed;
        };
        let received = subscriber.recv_healed(&mut self.healing).await;
        if matches!(received, TopicRecv::Ended(_)) {
            self.subscription = Subscription::Ended;
        }
        StreamStep::Item(Ok(received))
    }
}
