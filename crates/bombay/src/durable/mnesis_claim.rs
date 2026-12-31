//! Inbox point classification and writer claim acquisition for hosted Mnesis aggregates.

use mnesis_store::StreamKey;
use mnesis_store::inbox::CommandKey;

use super::command::record::{self, RecordedLookup};
use super::ledger::{self, Point, Window};
use super::mnesis_port::{Fresh, Mnesis, Offer};
use super::mnesis_types::{AuthorityError, Evidence, RecordError, Resolution};
use super::replay::SnapshotPolicy;
use super::{
    DeduplicationStop, DurableStoreBackend, EventCodec, Hosted, HostingEpoch, RecordedEvidence,
};

impl<Backend, A, Codec, Snap> Mnesis<Backend, A, Codec, Snap>
where
    Backend: DurableStoreBackend,
    A: Hosted,
    Codec: EventCodec<A>,
    Snap: SnapshotPolicy<Backend, A, Codec>,
{
    pub(super) async fn point(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<Point<Backend::AllPosition>, Resolution<A>> {
        let read = ledger::read_policy(self.family.store.raw(), stream, Some(key))
            .await
            .map_err(Resolution::from)?;
        Point::keyed(read).map_err(Resolution::Inbox)
    }

    pub(super) fn classify(
        stream: &StreamKey,
        offer: &Offer<'_>,
        point: Point<Backend::AllPosition>,
    ) -> Result<Fresh, Resolution<A>> {
        let Point {
            epoch,
            head,
            policy,
            lookup,
        } = point;
        let evidence = match record::classify(offer.command, lookup) {
            RecordedLookup::Missing => None,
            RecordedLookup::ConflictingPayload => Some(RecordedEvidence::ConflictingPayload),
            RecordedLookup::Matching(record) => {
                if record.recorded().receipt.version > head {
                    Some(RecordedEvidence::Unreadable(Evidence::Head {
                        head,
                        record: record.into_recorded(),
                    }))
                } else {
                    Some(RecordedEvidence::Matching(Evidence::Matching(record)))
                }
            }
            RecordedLookup::Unreadable(record) => {
                Some(RecordedEvidence::Unreadable(Evidence::Unreadable(record)))
            }
        };
        let window = match Window::read(stream.as_bytes(), policy) {
            Ok(window) => window,
            Err(cause) => {
                return Err(Resolution::policy(cause, evidence));
            }
        };
        if let Some(generation) = offer.command.retention_generation() {
            match window.current.classify_recorded(generation, evidence) {
                None => Ok(Fresh {
                    epoch,
                    head,
                    revision: window.revision,
                }),
                Some(DeduplicationStop::DuplicateRecorded(Evidence::Matching(record))) => {
                    Err(Self::decode_record(record))
                }
                Some(DeduplicationStop::Unreadable(Evidence::Unreadable(record))) => Err(
                    Resolution::Unreadable(RecordError::Format(record.diagnostic())),
                ),
                Some(DeduplicationStop::Unreadable(Evidence::Head { head, record })) => {
                    Err(Resolution::Unreadable(RecordError::Head {
                        head,
                        record: record::diagnostic(record),
                    }))
                }
                Some(stop) => Err(Resolution::retained(stop)),
            }
        } else {
            match evidence {
                None => Ok(Fresh {
                    epoch,
                    head,
                    revision: window.revision,
                }),
                Some(RecordedEvidence::ConflictingPayload) => {
                    Err(Resolution::Retention(DeduplicationStop::ConflictingPayload))
                }
                Some(RecordedEvidence::Matching(inner) | RecordedEvidence::Unreadable(inner)) => {
                    match inner {
                        Evidence::Matching(record) => Err(Self::decode_record(record)),
                        Evidence::Unreadable(record) => Err(Resolution::Unreadable(
                            RecordError::Format(record.diagnostic()),
                        )),
                        Evidence::Head { head, record } => {
                            Err(Resolution::Unreadable(RecordError::Head {
                                head,
                                record: record::diagnostic(record),
                            }))
                        }
                    }
                }
            }
        }
    }

    pub(super) fn decode_record(
        record: record::MatchingRecord<Backend::AllPosition>,
    ) -> Resolution<A> {
        match record.decode() {
            Ok(answer) => Resolution::Recovered {
                accepted: answer.accepted,
                version: answer.receipt.version,
            },
            Err(cause) => Resolution::Unreadable(RecordError::Result(cause.diagnostic())),
        }
    }

    /// Move the stream's writer epoch on from `prior`, fencing every older writer of it.
    pub(super) async fn claim(
        &self,
        stream: &StreamKey,
        prior: Option<HostingEpoch>,
    ) -> Result<HostingEpoch, AuthorityError> {
        ledger::transfer(self.family.store.raw(), stream, prior)
            .await
            .map_err(|cause| AuthorityError::Transfer { prior, cause })
    }
}
