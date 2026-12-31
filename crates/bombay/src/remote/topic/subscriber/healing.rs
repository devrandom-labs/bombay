//! Closing a publisher's sequence gap from its replay buffer before the
//! provenance tracker observes the publication that revealed it, and catching
//! up from each stored checkpoint when the subscription opens (`B6`,
//! `TOPIC-04`, `TOPIC-05`).

use core::future::Future;
use core::num::NonZeroUsize;
use core::ops::{ControlFlow, Range};
use core::time::Duration;
use std::collections::VecDeque;

use serde::de::DeserializeOwned;
use zenoh::sample::Sample;

use super::super::super::ingress::Charged;
use super::super::super::mesh::MeshIdentity;
use super::super::admission::{SignedTopicAdmission, TopicReplayCompleteness, TopicReplayedFrame};
use super::{TopicRecv, TopicReplayError, TopicSubscriber, VerifiedFrame, load_checkpoint};
use crate::ports::identity::{AuthorityTime, DiscoveryEpoch, NodeAid, RuntimeSessionId};
use crate::ports::topic::{
    PublisherKey, ScopedActorId, TopicCheckpoint, TopicCheckpointError, TopicCheckpointKey,
    TopicCheckpointPort, TopicContract, TopicPublicationBinding, TopicSequenceProvenance,
};

/// Bounds on fetching one publisher's missed publications before delivery.
///
/// A publication that arrives after a gap is held back while the frames
/// before it are fetched from its publisher's replay buffer, one page at a
/// time. A subscription that opens with stored checkpoints asks each
/// checkpointed publisher for what it published since in the same way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TopicHealingLimits {
    max_stashed_frames: NonZeroUsize,
    replay_timeout: Duration,
}

impl TopicHealingLimits {
    /// Frames held at once by default: the publication that revealed the gap
    /// and `63` replayed before it.
    pub const DEFAULT_MAX_STASHED_FRAMES: NonZeroUsize =
        const { NonZeroUsize::new(64).expect("default stash bound is non-zero") };

    /// How long one replay page may take by default.
    pub const DEFAULT_REPLAY_TIMEOUT: Duration = Duration::from_secs(5);

    /// The default bounds.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            max_stashed_frames: Self::DEFAULT_MAX_STASHED_FRAMES,
            replay_timeout: Self::DEFAULT_REPLAY_TIMEOUT,
        }
    }

    /// Hold at most `frames` at once, the publication that revealed the gap
    /// included. A bound of one leaves no room for a replayed frame beside
    /// that publication, so no gap is closed.
    ///
    /// While stored checkpoints are still being caught up, at most `frames`
    /// buffered live publications are taken between two catch-up pages.
    #[must_use]
    pub const fn with_max_stashed_frames(mut self, frames: NonZeroUsize) -> Self {
        self.max_stashed_frames = frames;
        self
    }

    /// Wait at most `timeout` for each replay page. A publisher that does
    /// not answer in that time is not asked again for that gap or checkpoint.
    #[must_use]
    pub const fn with_replay_timeout(mut self, timeout: Duration) -> Self {
        self.replay_timeout = timeout;
        self
    }

    /// The most frames held at once.
    #[must_use]
    pub const fn max_stashed_frames(&self) -> NonZeroUsize {
        self.max_stashed_frames
    }

    /// The longest wait for one replay page.
    #[must_use]
    pub const fn replay_timeout(&self) -> Duration {
        self.replay_timeout
    }
}

impl Default for TopicHealingLimits {
    fn default() -> Self {
        Self::standard()
    }
}

/// One publisher's gap being closed.
struct OpenGap<Payload> {
    /// The verified publication that revealed the gap, held until the frames
    /// before it were replayed. Replayed frames are accepted as publications
    /// of its session only.
    live: VerifiedFrame<Payload>,
    /// The highest sequence already observed, stashed or given up on: `None`
    /// before the session's first.
    after: Option<u64>,
}

/// One stored checkpoint whose publisher may have published since.
pub(super) struct ResumePoint {
    publisher: PublisherKey,
    runtime: RuntimeSessionId,
    epoch: DiscoveryEpoch,
    /// The highest sequence already stored, stashed or given up on.
    after: u64,
}

impl ResumePoint {
    /// Resume after what `checkpoint` stored.
    pub(super) fn after(checkpoint: &TopicCheckpoint) -> Self {
        Self {
            publisher: checkpoint.key.publisher.clone(),
            runtime: checkpoint.publisher_runtime.clone(),
            epoch: checkpoint.epoch,
            after: checkpoint.last_sequence,
        }
    }

    /// Whether `publication` belongs to the session the checkpoint was
    /// stored for.
    fn publishes(&self, publication: &TopicPublicationBinding) -> bool {
        publication.publisher.node == self.publisher.node
            && publication.publisher.actor == self.publisher.actor
            && publication.publisher.runtime == self.runtime
            && publication.epoch == self.epoch
    }
}

/// The buffered frames one publisher is asked for next: those after `after`,
/// and all of them without one.
pub(super) struct MissedFrames {
    publisher: NodeAid,
    after: Option<u64>,
}

/// One replay page from a session whose publications the subscription
/// accepts.
pub(super) struct ReplayedPage {
    /// What the session's publications carried when its node signed the
    /// page. Its sequence names no frame.
    session: TopicPublicationBinding,
    /// When the authority the page was verified under expires.
    trusted_until: AuthorityTime,
    replayed: Vec<TopicReplayedFrame>,
    completeness: TopicReplayCompleteness,
}

/// Whether a replay page left more to fetch.
enum PageProgress {
    More,
    Finished,
}

/// The frames of one subscription held back so its tracker observes each
/// publisher's sequences in order.
pub(super) struct GapHealing<Payload> {
    limits: TopicHealingLimits,
    /// Verified frames in the order the tracker must observe them.
    stash: VecDeque<VerifiedFrame<Payload>>,
    gap: Option<OpenGap<Payload>>,
    /// Stored checkpoints not caught up yet. The front one is fetched next.
    resuming: VecDeque<ResumePoint>,
    /// Buffered live samples still taken ahead of the next catch-up page.
    live_credit: usize,
}

impl<Payload> GapHealing<Payload> {
    pub(super) const fn new(limits: TopicHealingLimits) -> Self {
        Self {
            limits,
            stash: VecDeque::new(),
            gap: None,
            resuming: VecDeque::new(),
            live_credit: limits.max_stashed_frames.get(),
        }
    }

    /// Catch up from the first `bound` of `points` before waiting for live
    /// publications.
    pub(super) fn resume(
        &mut self,
        points: impl IntoIterator<Item = ResumePoint>,
        bound: NonZeroUsize,
    ) {
        self.resuming.extend(points.into_iter().take(bound.get()));
    }

    /// The next frame the provenance tracker observes, when one waits.
    pub(super) fn pop_ready(&mut self) -> Option<VerifiedFrame<Payload>> {
        self.stash.pop_front()
    }

    /// The fetch that goes on next: the one closing the open gap, and
    /// otherwise the one catching up from the next stored checkpoint.
    /// Without either the subscriber waits for its next live publication.
    pub(super) fn missed(&self) -> Option<MissedFrames> {
        self.gap.as_ref().map_or_else(
            || {
                self.resuming.front().map(|point| MissedFrames {
                    publisher: point.publisher.node.clone(),
                    after: Some(point.after),
                })
            },
            |gap| {
                Some(MissedFrames {
                    publisher: gap.live.binding.publisher.node.clone(),
                    after: gap.after,
                })
            },
        )
    }

    /// The actor on the node that [`Self::missed`] names whose frames are fetched.
    pub(super) fn missed_actor(&self) -> Option<&ScopedActorId> {
        self.gap.as_ref().map_or_else(
            || self.resuming.front().map(|point| &point.publisher.actor),
            |gap| Some(&gap.live.binding.publisher.actor),
        )
    }

    /// Whether a buffered live sample goes ahead of the next fetch: never
    /// ahead of an open gap, whose held publication waits for it, and
    /// [`TopicHealingLimits::max_stashed_frames`] in a row ahead of a
    /// catch-up page, so live traffic never starves a quiet publisher's.
    pub(super) const fn yields_to_live(&self) -> bool {
        self.gap.is_none() && self.live_credit > 0
    }

    /// Count one buffered live sample taken ahead of a catch-up page.
    pub(super) fn spend_live(&mut self) {
        if let Some(left) = self.live_credit.checked_sub(1) {
            self.live_credit = left;
        }
    }

    /// Whether one more frame fits beside `held` publications waiting
    /// outside the stash.
    fn fits(&self, held: usize) -> bool {
        self.stash
            .len()
            .checked_add(held)
            .is_some_and(|frames| frames < self.limits.max_stashed_frames.get())
    }

    /// Take the verified publication `live`: held back while the sequences
    /// `missing` before it are fetched, observed next otherwise.
    pub(super) fn admit(&mut self, missing: Option<Range<u64>>, live: VerifiedFrame<Payload>) {
        // A publication past a stored checkpoint of its own session reveals
        // everything that checkpoint was to resume.
        self.resuming.retain(|point| {
            !(point.publishes(&live.binding) && live.binding.sequence > point.after)
        });
        match missing.filter(|_| self.fits(1)) {
            Some(missing) => {
                self.gap = Some(OpenGap {
                    live,
                    after: missing.start.checked_sub(1),
                });
            }
            None => self.stash.push_back(live),
        }
    }

    /// Stop the fetch that [`Self::missed`] names. The publication an open
    /// gap holds is observed next, and the tracker reports whatever is
    /// still missing before it. A stored checkpoint is not asked for again.
    pub(super) fn abandon(&mut self) {
        match self.gap.take() {
            Some(gap) => self.stash.push_back(gap.live),
            None => drop(self.next_resume_point()),
        }
    }

    /// The held publication whose session the replayed frames belong to.
    pub(super) fn held(&self) -> Option<&VerifiedFrame<Payload>> {
        self.gap.as_ref().map(|gap| &gap.live)
    }

    /// Take the stored checkpoint whose catch-up page just ended.
    fn next_resume_point(&mut self) -> Option<ResumePoint> {
        self.live_credit = self.limits.max_stashed_frames.get();
        self.resuming.pop_front()
    }
}

impl<Payload: DeserializeOwned> GapHealing<Payload> {
    /// Stash one page of the fetch [`Self::missed`] names, in sequence
    /// order. The fetch ends once it is filled, the publisher's buffer is
    /// exhausted, the page is another session's, or it brings nothing new.
    /// The publication an open gap holds follows its last page.
    pub(super) fn take_page(&mut self, page: ReplayedPage) {
        if let Some(mut gap) = self.gap.take() {
            let before = gap.after;
            let until = gap.live.binding.sequence;
            let progress = if page.session.same_session(&gap.live.binding) {
                self.stash_page(page, &mut gap.after, Some(until), 1)
            } else {
                PageProgress::Finished
            };
            match progress {
                PageProgress::More if gap.after > before => self.gap = Some(gap),
                PageProgress::More | PageProgress::Finished => self.stash.push_back(gap.live),
            }
            return;
        }
        let Some(mut point) = self.next_resume_point() else {
            return;
        };
        if !point.publishes(&page.session) {
            return;
        }
        let mut after = Some(point.after);
        if let (PageProgress::More, Some(reached)) =
            (self.stash_page(page, &mut after, None, 0), after)
            && reached > point.after
        {
            point.after = reached;
            self.resuming.push_front(point);
        }
    }

    /// Stash the frames of `page` past `after` and before `until`, moving
    /// `after` over each, while one more fits beside `held` publications.
    fn stash_page(
        &mut self,
        page: ReplayedPage,
        after: &mut Option<u64>,
        until: Option<u64>,
        held: usize,
    ) -> PageProgress {
        let ReplayedPage {
            session,
            trusted_until,
            replayed,
            completeness,
        } = page;
        for frame in &replayed {
            if after.is_some_and(|after| frame.sequence <= after) {
                continue;
            }
            if until.is_some_and(|until| frame.sequence >= until) {
                return PageProgress::Finished;
            }
            if !self.fits(held) {
                return PageProgress::More;
            }
            *after = Some(frame.sequence);
            // A payload this subscriber cannot decode is skipped exactly as a
            // live one is: the tracker reports the frame after it as a gap.
            if let Ok(payload) = frame.decode::<Payload>() {
                self.stash.push_back(VerifiedFrame {
                    binding: TopicPublicationBinding {
                        sequence: frame.sequence,
                        ..session.clone()
                    },
                    payload,
                    trusted_until,
                });
            }
        }
        match completeness {
            TopicReplayCompleteness::Complete => PageProgress::Finished,
            TopicReplayCompleteness::Page {
                resume_after_sequence: resume,
            }
            | TopicReplayCompleteness::OversizedFrame { sequence: resume } => {
                resume_past(resume, after, until)
            }
            // The frames below the floor are gone: the tracker reports the
            // first one still held as the gap they leave.
            TopicReplayCompleteness::Truncated { floor } => floor
                .checked_sub(1)
                .map_or(PageProgress::Finished, |evicted| {
                    resume_past(evicted, after, until)
                }),
        }
    }
}

/// Move `after` to at least `resume`, and say whether a frame before `until`
/// may follow it.
fn resume_past(resume: u64, after: &mut Option<u64>, until: Option<u64>) -> PageProgress {
    let reached = after.map_or(resume, |after| after.max(resume));
    *after = Some(reached);
    let unfetched = reached
        .checked_add(1)
        .is_some_and(|next| until.is_none_or(|until| next < until));
    if unfetched {
        PageProgress::More
    } else {
        PageProgress::Finished
    }
}

impl<Payload: DeserializeOwned, Id: MeshIdentity, C: TopicCheckpointPort>
    TopicSubscriber<Payload, Id, C>
{
    /// Receive like [`Self::recv`], fetching what each
    /// [`TopicContract::ReplayableHistory`] publisher sent and this
    /// subscription missed before delivering past it.
    ///
    /// Each stored checkpoint `healing` resumes from is caught up first: its
    /// publisher is asked for the frames after it, page by page, whether or
    /// not that publisher publishes again. A publication that arrives after
    /// a gap is held back while the frames before it are fetched, and so is
    /// the first one received from a publisher with no stored checkpoint,
    /// whose session's earlier frames are fetched from its first. The
    /// tracker then observes every recovered frame, and the held one, as
    /// [`TopicSequenceProvenance::InOrder`]. Frames the publisher no longer
    /// buffers stay missing, and the frame after them is delivered as the
    /// gap it is. A publisher that does not answer, or answers for another
    /// session, ends that fetch and nothing else.
    ///
    /// A publication the tracker already observed, the live copy of a frame
    /// a page delivered first or one a stored checkpoint already covers, is
    /// not delivered again.
    pub(super) async fn recv_healed(
        &mut self,
        healing: &mut GapHealing<Payload>,
    ) -> TopicRecv<Payload, C::Error> {
        let checkpoints = self.checkpoints.clone();
        let mut load = move |key| load_checkpoint(checkpoints.clone(), key);
        loop {
            if let Some(frame) = healing.pop_ready() {
                if let Err(ended) = self.recheck_authority_now() {
                    return TopicRecv::Ended(ended);
                }
                // A frame whose authority lapsed while it waited is dropped,
                // and the tracker reports the next as a gap.
                if self.trusts(&frame)
                    && let Some(provenance) = self.observe(&frame)
                    && !self.repeats(&provenance)
                {
                    return self.received(frame, provenance);
                }
                continue;
            }
            let Some(MissedFrames { publisher, after }) = healing.missed() else {
                let charged = match self.pop_next_charged().await {
                    Ok(charged) => charged,
                    Err(ended) => return TopicRecv::Ended(ended),
                };
                if let ControlFlow::Break(ended) =
                    Box::pin(self.admit_live(healing, charged, &mut load)).await
                {
                    return ended;
                }
                continue;
            };
            if healing.yields_to_live() {
                match self.try_pop_charged() {
                    Ok(Some(charged)) => {
                        healing.spend_live();
                        if let ControlFlow::Break(ended) =
                            Box::pin(self.admit_live(healing, charged, &mut load)).await
                        {
                            return ended;
                        }
                        continue;
                    }
                    Ok(None) => {}
                    Err(ended) => return TopicRecv::Ended(ended),
                }
            }
            let fetched = Box::pin(self.request_signed_replay(
                &publisher,
                healing.missed_actor(),
                after,
                healing.limits.replay_timeout,
            ))
            .await;
            match fetched {
                Ok(signed) => match self.accept_page(&publisher, signed) {
                    Some(page) if healing.held().is_none_or(|held| self.trusts(held)) => {
                        healing.take_page(page);
                    }
                    Some(_) | None => healing.abandon(),
                },
                Err(TopicReplayError::PublisherRevoked | TopicReplayError::Remote(_)) => {
                    healing.abandon();
                }
                Err(TopicReplayError::Ended(ended)) => return TopicRecv::Ended(ended),
            }
        }
    }

    /// Check the buffered sample `charged` and hand its publication to
    /// `healing` with the sequences missing before it.
    async fn admit_live<Loader, LoadFut>(
        &mut self,
        healing: &mut GapHealing<Payload>,
        charged: Charged<Sample>,
        load: &mut Loader,
    ) -> ControlFlow<TopicRecv<Payload, C::Error>>
    where
        Loader: FnMut(TopicCheckpointKey) -> LoadFut,
        LoadFut: Future<Output = Result<Option<TopicCheckpoint>, TopicCheckpointError<C::Error>>>,
    {
        let Some(live) = self.verify_charged(charged, load).await? else {
            return ControlFlow::Continue(());
        };
        let missing = (self.contract == TopicContract::ReplayableHistory)
            .then(|| {
                self.tracker.missing_before(
                    &live.binding.publisher,
                    live.binding.epoch,
                    live.binding.sequence,
                )
            })
            .flatten();
        healing.admit(missing, live);
        ControlFlow::Continue(())
    }

    /// Whether a publication observed as `provenance` is one this
    /// replayable subscription already delivered or resumed past.
    fn repeats(&self, provenance: &TopicSequenceProvenance) -> bool {
        self.contract == TopicContract::ReplayableHistory
            && matches!(provenance, TopicSequenceProvenance::Duplicate { .. })
    }

    /// The page `signed` carries, when this subscription accepts
    /// publications of the session that sent it from `publisher`.
    ///
    /// A replayed frame carries no proof of its own: the reply its node
    /// signed vouches for it. The session that reply names passes what a
    /// live publication of it passes: this subscription's deployment,
    /// tenant, topic, contract and schema, an authority that has not
    /// expired, the revocation floors, and the identity's inbound
    /// authorization under the reply's own evidence.
    fn accept_page(
        &self,
        publisher: &NodeAid,
        signed: SignedTopicAdmission,
    ) -> Option<ReplayedPage> {
        let SignedTopicAdmission {
            admission,
            evidence,
        } = signed;
        let session = admission.publisher?.session().ok()?;
        let identity = self.mesh.identity_ref();
        if admission.topic != self.topic.as_str()
            || &session.deployment != identity.deployment()
            || &session.tenant != identity.tenant()
            || session.topic != self.topic
            || session.contract != self.contract
            || session.schema_version != self.schema_version
            || session.publisher.node != *publisher
        {
            return None;
        }
        let trusted_until = session.expires_at.min(evidence.expires_at);
        if identity.authority_time() >= trusted_until
            || self
                .mesh
                .check_topic_publication_revision(&session)
                .is_err()
            || identity
                .authorize_inbound_publication(&evidence, &session)
                .is_err()
        {
            return None;
        }
        Some(ReplayedPage {
            session,
            trusted_until,
            replayed: admission.replayed,
            completeness: admission.completeness,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::tests::session;
    use super::*;
    use crate::ports::identity::ActorName;
    use crate::ports::topic::TopicPublisherId;

    const TRUSTED_UNTIL: AuthorityTime = AuthorityTime(900);

    fn publication(sequence: u64) -> TopicPublicationBinding {
        TopicPublicationBinding {
            sequence,
            ..session()
        }
    }

    fn live(sequence: u64) -> VerifiedFrame<u64> {
        VerifiedFrame {
            binding: publication(sequence),
            payload: sequence,
            trusted_until: TRUSTED_UNTIL,
        }
    }

    fn replayed(sequence: u64) -> TopicReplayedFrame {
        TopicReplayedFrame {
            sequence,
            payload_json: sequence.to_string().into_boxed_str(),
        }
    }

    /// One page the session of [`live`] signed.
    fn page(
        sequences: impl IntoIterator<Item = u64>,
        completeness: TopicReplayCompleteness,
    ) -> ReplayedPage {
        ReplayedPage {
            session: session(),
            trusted_until: TRUSTED_UNTIL,
            replayed: sequences.into_iter().map(replayed).collect(),
            completeness,
        }
    }

    /// The stored checkpoint of `publisher`'s session at `last_sequence`.
    fn checkpointed(publisher: &TopicPublisherId, last_sequence: u64) -> ResumePoint {
        ResumePoint {
            publisher: publisher.key(),
            runtime: publisher.runtime.clone(),
            epoch: session().epoch,
            after: last_sequence,
        }
    }

    /// Another publisher on the node of [`session`].
    fn other_actor() -> TopicPublisherId {
        let mut publisher = session().publisher;
        publisher.actor.name = ActorName::try_from(Box::from("refunds")).expect("valid actor");
        publisher
    }

    fn restarted() -> TopicPublisherId {
        TopicPublisherId {
            runtime: RuntimeSessionId::try_from(Box::from("restarted-rt")).expect("valid runtime"),
            ..session().publisher
        }
    }

    fn bound(frames: usize) -> NonZeroUsize {
        NonZeroUsize::new(frames).expect("positive bound")
    }

    fn healing(max_stashed_frames: usize) -> GapHealing<u64> {
        GapHealing::new(
            TopicHealingLimits::standard().with_max_stashed_frames(bound(max_stashed_frames)),
        )
    }

    /// What one healing step asks for, in a comparable shape.
    #[derive(Debug, Eq, PartialEq)]
    enum Asked {
        Observe { sequence: u64, payload: u64 },
        Replay { after: Option<u64> },
        Receive,
    }

    fn next(healing: &mut GapHealing<u64>) -> Asked {
        if let Some(frame) = healing.pop_ready() {
            return Asked::Observe {
                sequence: frame.binding.sequence,
                payload: frame.payload,
            };
        }
        healing
            .missed()
            .map_or(Asked::Receive, |MissedFrames { publisher, after }| {
                assert_eq!(publisher, session().publisher.node);
                Asked::Replay { after }
            })
    }

    fn observed(healing: &mut GapHealing<u64>, sequences: impl IntoIterator<Item = u64>) {
        for sequence in sequences {
            let asked = next(healing);
            assert_eq!(
                asked,
                Asked::Observe {
                    sequence,
                    payload: sequence
                }
            );
        }
    }

    fn asked(healing: &mut GapHealing<u64>, expected: &Asked) {
        let asked = next(healing);
        assert_eq!(&asked, expected);
    }

    fn replay_after(healing: &mut GapHealing<u64>, after: u64) {
        asked(healing, &Asked::Replay { after: Some(after) });
    }

    #[test]
    fn a_publication_with_nothing_missing_is_observed_next() {
        let mut healing = healing(64);
        healing.admit(None, live(5));
        observed(&mut healing, [5]);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn missed_frames_are_fetched_page_by_page_and_observed_before_the_held_one() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        replay_after(&mut healing, 4);
        healing.take_page(page(
            5..=7,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 7,
            },
        ));
        observed(&mut healing, 5..=7);
        replay_after(&mut healing, 7);
        healing.take_page(page(8..=9, TopicReplayCompleteness::Complete));
        observed(&mut healing, 8..=10);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_publication_of_an_unobserved_session_fetches_from_its_first_frame() {
        let mut healing = healing(64);
        healing.admit(Some(0..3), live(3));
        asked(&mut healing, &Asked::Replay { after: None });
        healing.take_page(page(
            0..=0,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 0,
            },
        ));
        observed(&mut healing, [0]);
        replay_after(&mut healing, 0);
        healing.take_page(page(0..=3, TopicReplayCompleteness::Complete));
        observed(&mut healing, 1..=3);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_page_larger_than_the_stash_is_taken_in_bounded_pieces() {
        let mut healing = healing(3);
        healing.admit(Some(5..10), live(10));
        // The held publication and two replayed frames are the whole stash.
        for (after, fetched) in [(4_u64, 5_u64..=6), (6, 7..=8)] {
            replay_after(&mut healing, after);
            healing.take_page(page(5..=9, TopicReplayCompleteness::Complete));
            assert_eq!(healing.stash.len(), 2);
            observed(&mut healing, fetched);
        }
        replay_after(&mut healing, 8);
        healing.take_page(page(5..=9, TopicReplayCompleteness::Complete));
        observed(&mut healing, 9..=10);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_stash_of_one_frame_fetches_nothing() {
        let mut healing = healing(1);
        healing.admit(Some(5..10), live(10));
        observed(&mut healing, [10]);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn frames_the_publisher_no_longer_buffers_stay_missing() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        replay_after(&mut healing, 4);
        healing.take_page(page(8..=12, TopicReplayCompleteness::Complete));
        // Nothing at or past the held publication is taken from a replay.
        observed(&mut healing, 8..=10);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_page_of_another_session_is_refused_whole() {
        let mut other_topic = session();
        other_topic.topic = "events/refunds".parse().expect("valid topic");
        let other_sessions = [
            TopicPublicationBinding {
                publisher: restarted(),
                ..session()
            },
            TopicPublicationBinding {
                publisher: other_actor(),
                ..session()
            },
            other_topic,
        ];
        for other in other_sessions {
            let mut healing = healing(64);
            healing.admit(Some(5..10), live(10));
            replay_after(&mut healing, 4);
            healing.take_page(ReplayedPage {
                session: other,
                ..page(5..=9, TopicReplayCompleteness::Complete)
            });
            observed(&mut healing, [10]);
            asked(&mut healing, &Asked::Receive);
        }
    }

    #[test]
    fn replayed_frames_carry_the_authority_their_own_reply_was_signed_under() {
        // The publisher's grant was renewed after it sent the held
        // publication: the reply states a later expiry and revision.
        let renewed = TopicPublicationBinding {
            authority_revision: 4,
            expires_at: AuthorityTime(1_800),
            ..session()
        };
        let renewed_until = AuthorityTime(1_500);
        let mut healing = healing(64);
        healing.admit(Some(5..8), live(7));
        replay_after(&mut healing, 4);
        healing.take_page(ReplayedPage {
            session: renewed.clone(),
            trusted_until: renewed_until,
            ..page(5..=6, TopicReplayCompleteness::Complete)
        });

        for sequence in 5..=6 {
            let frame = healing.pop_ready().expect("a replayed frame waits");
            assert_eq!(
                frame.binding,
                TopicPublicationBinding {
                    sequence,
                    ..renewed.clone()
                }
            );
            assert_eq!(frame.trusted_until, renewed_until);
            assert_eq!(frame.payload, sequence);
        }
        let held = healing.pop_ready().expect("the held publication follows");
        assert_eq!(held.binding, publication(7));
        assert_eq!(held.trusted_until, TRUSTED_UNTIL);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_page_that_brings_nothing_new_ends_the_fetch() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        replay_after(&mut healing, 4);
        healing.take_page(page(
            3..=4,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 4,
            },
        ));
        observed(&mut healing, [10]);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn an_undecodable_or_oversized_frame_is_skipped_and_the_fetch_goes_on() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        replay_after(&mut healing, 4);
        let mut undecodable = page(
            5..=6,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 6,
            },
        );
        undecodable.replayed[0].payload_json = Box::from("\"not a number\"");
        healing.take_page(undecodable);
        observed(&mut healing, [6]);
        replay_after(&mut healing, 6);
        healing.take_page(page(
            [],
            TopicReplayCompleteness::OversizedFrame { sequence: 7 },
        ));
        replay_after(&mut healing, 7);
        healing.take_page(page(8..=9, TopicReplayCompleteness::Complete));
        observed(&mut healing, 8..=10);
    }

    #[test]
    fn a_truncated_history_resumes_at_its_floor_and_leaves_the_evicted_frames_missing() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        replay_after(&mut healing, 4);
        healing.take_page(page([], TopicReplayCompleteness::Truncated { floor: 8 }));
        replay_after(&mut healing, 7);
        healing.take_page(page(8..=9, TopicReplayCompleteness::Complete));
        observed(&mut healing, 8..=10);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_history_truncated_past_the_held_publication_ends_the_fetch() {
        for floor in [0, 10, 42] {
            let mut healing = healing(64);
            healing.admit(Some(5..10), live(10));
            replay_after(&mut healing, 4);
            healing.take_page(page([], TopicReplayCompleteness::Truncated { floor }));
            observed(&mut healing, [10]);
            asked(&mut healing, &Asked::Receive);
        }
    }

    #[test]
    fn abandoning_the_fetch_observes_the_held_publication() {
        let mut healing = healing(64);
        healing.admit(Some(5..10), live(10));
        assert_eq!(
            healing.held().map(|held| held.binding.sequence),
            Some(10),
            "the held publication names the session to trust"
        );
        healing.abandon();
        assert!(healing.held().is_none());
        observed(&mut healing, [10]);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_stored_checkpoint_is_caught_up_page_by_page_with_no_live_publication() {
        let mut healing = healing(3);
        healing.resume([checkpointed(&session().publisher, 4)], bound(8));
        assert!(healing.held().is_none(), "no publication waits for it");
        replay_after(&mut healing, 4);
        // With no publication held, a page fills the whole stash.
        healing.take_page(page(
            3..=9,
            TopicReplayCompleteness::Page {
                resume_after_sequence: 9,
            },
        ));
        assert_eq!(healing.stash.len(), 3);
        observed(&mut healing, 5..=7);
        replay_after(&mut healing, 7);
        healing.take_page(page(8..=9, TopicReplayCompleteness::Complete));
        observed(&mut healing, 8..=9);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_checkpoint_whose_publisher_answers_nothing_new_is_caught_up() {
        for nothing_new in [
            page([], TopicReplayCompleteness::Complete),
            page(
                3..=4,
                TopicReplayCompleteness::Page {
                    resume_after_sequence: 4,
                },
            ),
        ] {
            let mut healing = healing(64);
            healing.resume([checkpointed(&session().publisher, 4)], bound(8));
            replay_after(&mut healing, 4);
            healing.take_page(nothing_new);
            asked(&mut healing, &Asked::Receive);
        }
    }

    #[test]
    fn a_checkpoint_whose_publisher_is_gone_or_restarted_is_skipped_for_the_next() {
        let mut healing = healing(64);
        healing.resume(
            [
                checkpointed(&session().publisher, 4),
                checkpointed(&other_actor(), 7),
                checkpointed(&restarted(), 9),
            ],
            bound(8),
        );
        // The first publisher does not answer.
        replay_after(&mut healing, 4);
        healing.abandon();
        // The second answers for another session than the one stored.
        replay_after(&mut healing, 7);
        healing.take_page(page(8..=9, TopicReplayCompleteness::Complete));
        // The third is caught up all the same.
        replay_after(&mut healing, 9);
        healing.take_page(ReplayedPage {
            session: TopicPublicationBinding {
                publisher: restarted(),
                ..session()
            },
            ..page(10..=10, TopicReplayCompleteness::Complete)
        });
        observed(&mut healing, [10]);
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn no_more_checkpoints_than_the_bound_are_caught_up() {
        let mut healing = healing(64);
        healing.resume(
            [4, 7, 9].map(|stored| checkpointed(&session().publisher, stored)),
            bound(2),
        );
        for after in [4, 7] {
            replay_after(&mut healing, after);
            healing.abandon();
        }
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn a_live_publication_past_its_checkpoint_takes_over_the_catch_up() {
        let mut healing = healing(64);
        healing.resume(
            [
                checkpointed(&session().publisher, 4),
                checkpointed(&other_actor(), 7),
            ],
            bound(8),
        );
        // One at the checkpoint reveals nothing: the catch-up still runs.
        healing.admit(None, live(4));
        observed(&mut healing, [4]);
        replay_after(&mut healing, 4);

        healing.admit(Some(5..10), live(10));
        assert_eq!(
            healing.held().map(|held| held.binding.sequence),
            Some(10),
            "the fetch is the held publication's from here on"
        );
        replay_after(&mut healing, 4);
        healing.take_page(page(5..=12, TopicReplayCompleteness::Complete));
        observed(&mut healing, 5..=10);
        // Only the other publisher's checkpoint is left to catch up.
        replay_after(&mut healing, 7);
        healing.abandon();
        asked(&mut healing, &Asked::Receive);
    }

    #[test]
    fn buffered_live_samples_go_ahead_of_a_catch_up_page_a_bounded_number_in_a_row() {
        let mut healing = healing(2);
        healing.resume(
            [4, 7].map(|stored| checkpointed(&session().publisher, stored)),
            bound(8),
        );
        for _sample in 0..2 {
            assert!(healing.yields_to_live());
            healing.spend_live();
        }
        assert!(
            !healing.yields_to_live(),
            "the catch-up page goes next, whatever is buffered"
        );
        replay_after(&mut healing, 4);
        healing.take_page(page([], TopicReplayCompleteness::Complete));
        assert!(healing.yields_to_live(), "each page renews the allowance");
        healing.spend_live();
        healing.spend_live();
        assert!(!healing.yields_to_live());
        replay_after(&mut healing, 7);
        healing.abandon();
        assert!(healing.yields_to_live(), "and so does a fetch that ended");

        // A held publication waits for its gap: nothing goes ahead of that.
        healing.admit(Some(5..10), live(10));
        assert!(!healing.yields_to_live());
    }
}
