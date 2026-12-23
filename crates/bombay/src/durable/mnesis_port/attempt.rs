//! One prepared command: fenced submission, confirmation and typed refusal.

use mnesis::Version;
use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandLookup, PolicyInbox, PolicyRevision};

use crate::entity::EntityId;

use super::super::command::record::{self, RecordedLookup};
use super::super::command::{self, OutboxPrepareContext, PrepareInput};
use super::super::ledger::{self, Fence, Submission};
use super::super::placement::Assignments;
use super::super::replay::SnapshotPolicy;
use super::super::{CommandOffer, Decide, DeduplicationStop, EventCodec, Hosted};
use super::{
    Cache, Claim, Execution, IdOf, Mnesis, ProgressOf, RecordError, Resolution, ResolutionOf, Run,
    RunOf, Writer,
};

const MAX_STALE_POLICY_RETRIES: usize = 4;

struct SubmitFence<'a> {
    claim: &'a mut Claim,
    floor: &'a mut Option<Version>,
    writer_revision: &'a mut PolicyRevision,
}

impl<Backend, A, Codec, Authority, Snap> Mnesis<Backend, A, Codec, Authority, Snap>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    async fn submit_prepared(
        &self,
        fence_state: &mut SubmitFence<'_>,
        prepared: &command::Prepared<'_, A>,
        execution: &mut Execution<'_, '_>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> Result<Submission<Backend::AllPosition, Backend::Error>, RunOf<Backend, A, Codec, Authority>>
    {
        let epoch = fence_state.claim.epoch();
        let expected = prepared.write().expected;
        let mut stale_policy_retries = 0usize;
        loop {
            let write = prepared.write();
            let fence = Fence {
                key: execution.offer.key,
                revision: execution.revision,
                epoch,
            };
            progress.submitted();
            let submission =
                ledger::submit(self.family.store.raw(), execution.stream, fence, write).await;
            let Submission::StalePolicy(point) = submission else {
                return Ok(submission);
            };
            if !execution.offer.command.is_outbox_delivery()
                || stale_policy_retries >= MAX_STALE_POLICY_RETRIES
            {
                return Ok(Submission::StalePolicy(point));
            }
            Self::check_writer_parts(epoch, fence_state.floor, point.epoch, point.head)?;
            Self::check_revision_parts(fence_state.writer_revision, &point).map_err(Run::Done)?;
            let fresh = Self::classify(execution.stream, execution.offer, point, progress)
                .map_err(Run::Done)?;
            if fresh.head != expected {
                return Ok(Submission::Conflict { actual: fresh.head });
            }
            execution.revision = fresh.revision;
            stale_policy_retries += 1;
            self.admit(fence_state.claim).await?;
        }
    }

    pub(in crate::durable) async fn attempt(
        &self,
        id: &EntityId<IdOf<A>>,
        writer: &mut Writer<A, Codec>,
        mut execution: Execution<'_, '_>,
        command: Box<dyn Decide<A>>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let epoch = writer.claim.epoch();
        let origin_scope = execution
            .offer
            .command
            .has_event_metadata()
            .then(|| self.outbox_scope(id));
        let Writer {
            claim,
            floor,
            revision: writer_revision,
            cache,
        } = writer;
        let Cache::Ready(root) = cache else {
            unreachable!("attempt requires the verified root");
        };
        let prepared = match command::prepare(PrepareInput {
            root,
            codec: self.family.codec.as_ref(),
            offer: execution.offer.command,
            command,
            receipts: self.receipts,
            outbox: origin_scope.as_ref().map(|scope| OutboxPrepareContext {
                origin_scope: scope,
                epoch,
            }),
        }) {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(cause)) => return Run::Done(Resolution::Rejected(cause)),
            Err(cause) => return Run::Done(Resolution::Prepare(cause)),
        };
        if let Err(run) = self.admit(claim).await {
            return run;
        }
        let expected = prepared.write().expected;
        let mut fence_state = SubmitFence {
            claim,
            floor,
            writer_revision,
        };
        let result = match self
            .submit_prepared(&mut fence_state, &prepared, &mut execution, progress)
            .await
        {
            Ok(submission) => submission,
            Err(run) => {
                let discarded = prepared.discard();
                let settled = self.settle_refusal(run, progress);
                writer.discard_behind_floor();
                drop(discarded);
                return settled;
            }
        };
        if let Submission::Committed(receipt) = result {
            let command::Confirmed { answer, cache } = prepared.confirm(receipt);
            let receipt_check = cache.as_ref().map(drop).map_err(|cause| *cause);
            if receipt_check.is_err() {
                self.escalate_fatal_fault();
            }
            let version = answer.receipt.version;
            progress.settle(Resolution::Committed {
                answer,
                receipt_check,
            });
            match cache {
                Ok(cache) => {
                    writer.floor = version;
                    if cache.apply().is_err() {
                        writer.cache = Cache::Reload;
                    } else {
                        self.maybe_commit_snapshot(
                            execution.stream,
                            expected,
                            version,
                            &writer.cache,
                        )
                        .await;
                    }
                }
                Err(_) => writer.cache = Cache::Reload,
            }
            return Run::Settled;
        }
        let discarded = prepared.discard();
        let replacement = match &result {
            Submission::StaleAuthority { .. } | Submission::StalePolicy(_) => None,
            _ => Some(Cache::Reload),
        };
        let run = Self::refused(writer, execution, expected, result, progress);
        let settled = self.settle_refusal(run, progress);
        if let Some(replacement) = replacement {
            writer.cache = replacement;
        } else {
            writer.discard_behind_floor();
        }
        drop(discarded);
        settled
    }

    async fn maybe_commit_snapshot(
        &self,
        stream: &StreamKey,
        expected: Option<Version>,
        version: Option<Version>,
        cache: &Cache<A, Codec>,
    ) {
        if let (Some(new_version), Cache::Ready(root)) = (version, cache)
            && self.snapshots.should_persist(expected, new_version)
            && let Ok(state) = root.state()
        {
            self.snapshots
                .commit(
                    &self.family.store,
                    &self.family.codec,
                    stream,
                    new_version,
                    state,
                )
                .await;
        }
    }

    fn settle_refusal(
        &self,
        run: RunOf<Backend, A, Codec, Authority>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        match run {
            Run::Done(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                Run::Settled
            }
            Run::Drain(result) => {
                if result.is_fatal_store_fault() {
                    self.escalate_fatal_fault();
                }
                progress.settle(result);
                Run::SettledDrain
            }
            settled @ (Run::Settled | Run::SettledDrain) => settled,
        }
    }

    fn refused(
        writer: &mut Writer<A, Codec>,
        execution: Execution<'_, '_>,
        expected: Option<Version>,
        submission: Submission<Backend::AllPosition, Backend::Error>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> RunOf<Backend, A, Codec, Authority> {
        let Execution {
            offer,
            stream,
            revision,
        } = execution;
        let result = match submission {
            Submission::Conflict { actual } => {
                writer.floor = writer.floor.max(actual);
                Resolution::Conflict { expected, actual }
            }
            Submission::StaleAuthority { current } => {
                let offered = writer.claim.epoch();
                let run = Self::check_epoch(offered, current).expect_err("native epoch differs");
                return run;
            }
            Submission::Regressed { actual } => Resolution::Regressed {
                floor: expected,
                actual,
            },
            Submission::Invalid(cause) => {
                return Run::Drain(Resolution::Inbox(cause));
            }
            Submission::Uncertain(cause) => Resolution::Uncertain(cause),
            Submission::StalePolicy(point) => {
                if let Err(run) = Self::check_writer(writer, point.epoch, point.head) {
                    return run;
                }
                if let Err(result) = Self::check_revision(writer, &point) {
                    return Run::Done(result);
                }
                match Self::classify(stream, offer, point, progress) {
                    Err(result) => result,
                    Ok(fresh) => Resolution::PolicyChanged {
                        expected: revision,
                        current: fresh.revision,
                    },
                }
            }
            Submission::Replayed(record) => {
                Self::replayed(offer.command, CommandLookup::Recorded(record), progress)
            }
            Submission::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            Submission::Committed(_) => unreachable!("confirmation consumes the prepared command"),
        };
        Run::Done(result)
    }

    fn replayed(
        command: &CommandOffer,
        lookup: CommandLookup<Backend::AllPosition>,
        progress: &mut ProgressOf<Backend, A, Codec, Authority>,
    ) -> ResolutionOf<Backend, A, Codec, Authority> {
        match record::classify(command, lookup) {
            RecordedLookup::Matching(record) => Self::decode_record(record, progress),
            RecordedLookup::Unreadable(record) => {
                Resolution::Unreadable(RecordError::Format(record))
            }
            RecordedLookup::ConflictingPayload => {
                Resolution::Retention(DeduplicationStop::ConflictingPayload)
            }
            RecordedLookup::Missing => unreachable!("replay returns an original record"),
        }
    }
}
