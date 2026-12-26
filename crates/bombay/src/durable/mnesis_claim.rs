//! Placement scope resolution, inbox point classification, and writer claim
//! acquisition for hosted Mnesis aggregates.

use std::sync::Arc;

use mnesis_store::StreamKey;
use mnesis_store::inbox::{CommandKey, PolicyInbox};

use crate::domain::placement::{LeaseLossRestriction, PeerHealth};
use crate::entity::{EntityId, HostIdentity};

use super::command::record::{self, RecordedLookup};
use super::error_cause::SharedError;
use super::ledger::{self, Point, Window};
use super::mnesis_port::{
    AssignedKeys, Fresh, HorizonBounds, IdOf, Mnesis, Offer, Run, RunOf, SelectedScope, Streams,
    WriterTarget,
};
use super::mnesis_types::{
    AssignedClaim, AuthorityError, Claim, Evidence, RecordError, Resolution,
};
use super::namespace::ScopeError;
use super::placement::{AdmissionRefusal, AssignmentRequest, Assignments, PlacementScope};
use super::{
    DeduplicationStop, DurabilityMode, EventCodec, Hosted, HostingEpoch, RecordedEvidence,
};

impl<Backend, A, Codec, Authority, Snap, Mig> Mnesis<Backend, A, Codec, Authority, Snap, Mig>
where
    Backend: PolicyInbox + 'static,
    A: Hosted,
    Codec: EventCodec<A>,
    Authority: Assignments<IdOf<A>>,
    Snap: super::replay::SnapshotPolicy<Backend, A, Codec>,
    Mig: 'static,
{
    pub(super) fn select_scope(
        &self,
        id: &EntityId<IdOf<A>>,
    ) -> Result<SelectedScope, ScopeError<SharedError>> {
        let Some(namespace) = &self.namespace else {
            return Err(ScopeError::Unscoped);
        };
        let placement = match &self.family.streams {
            Streams::Dedicated
            | Streams::Shared {
                mode: DurabilityMode::Local,
                ..
            } => namespace.textual_placement(id)?,
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            } => {
                match assigned
                    .authority
                    .placement(id.get())
                    .map_err(|cause| ScopeError::PlacementMap(SharedError::new(cause)))?
                {
                    Some(actor) => namespace.mapped(actor)?,
                    None if assigned.keys == AssignedKeys::Shared => {
                        namespace.textual_placement(id)?
                    }
                    None => return Err(ScopeError::Unmapped),
                }
            }
        };
        Ok(SelectedScope { placement })
    }

    /// The placement scope this family resolves for `id`.
    pub(super) fn placement_scope(
        &self,
        id: &EntityId<IdOf<A>>,
    ) -> Result<PlacementScope, ScopeError<SharedError>> {
        self.select_scope(id).map(|selected| selected.placement)
    }

    pub(super) fn check_scope(
        &self,
        id: &EntityId<IdOf<A>>,
        host: Option<&HostIdentity>,
    ) -> Result<Option<PlacementScope>, AuthorityError> {
        let assigned = matches!(
            self.family.streams,
            Streams::Shared {
                mode: DurabilityMode::Assigned(_),
                ..
            }
        );
        if !assigned {
            return Ok(None);
        }
        if let Some(namespace) = &self.namespace
            && let Some(host) = host
            && &host.deployment != namespace.deployment()
        {
            return Err(AuthorityError::WrongDeployment {
                expected: namespace.deployment().clone(),
                observed: host.deployment.clone(),
            });
        }
        let scope = self.select_scope(id).map_err(|cause| match cause {
            ScopeError::PlacementMap(error) => AuthorityError::PlacementMap(error),
            other => AuthorityError::Scope(other),
        })?;
        Ok(Some(scope.placement))
    }

    pub(super) async fn point(
        &self,
        stream: &StreamKey,
        key: CommandKey,
    ) -> Result<Point<Backend::AllPosition>, Resolution<A>> {
        let read = ledger::read_policy(self.family.store.raw(), stream, Some(key))
            .await
            .map_err(|cause| Resolution::Read(SharedError::new(cause)))?;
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
        let horizon = Some(HorizonBounds {
            issued_through: window.current.issued_through(),
            expired_through: window.current.expired_through(),
        });
        if let Some(generation) = offer.command.retention_generation() {
            match window.current.classify_recorded(generation, evidence) {
                None => Ok(Fresh {
                    epoch,
                    head,
                    revision: window.revision,
                    horizon,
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
                    horizon,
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

    pub(super) async fn claim(
        &self,
        id: &EntityId<IdOf<A>>,
        stream: &StreamKey,
        prior: Option<HostingEpoch>,
        target: Option<WriterTarget<'_>>,
    ) -> Result<Claim, AuthorityError> {
        let store = self.family.store.raw();
        let (
            Some(namespace),
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            },
        ) = (&self.namespace, &self.family.streams)
        else {
            return ledger::transfer(store, stream, prior)
                .await
                .map(Claim::Local)
                .map_err(|cause| AuthorityError::Transfer {
                    prior,
                    reservation: None,
                    cause,
                });
        };
        let WriterTarget { scope, holder } = target.ok_or(AuthorityError::MissingHostIdentity)?;
        let reservation = assigned
            .authority
            .reserve(AssignmentRequest {
                id: id.get(),
                scope,
                holder,
                family: namespace.family(),
            })
            .await
            .map_err(|cause| AuthorityError::Reserve(SharedError::new(cause)))?;
        if &reservation.target().scope != scope {
            return Err(AuthorityError::WrongScope {
                expected: scope.clone(),
                reservation: Box::new(reservation),
            });
        }
        if &reservation.target().holder != holder {
            return Err(AuthorityError::WrongTarget {
                expected: holder.clone(),
                reservation: Box::new(reservation),
            });
        }
        let family = namespace.family();
        if reservation.family() != family {
            return Err(AuthorityError::WrongFamily {
                expected: family.clone(),
                reservation: Box::new(reservation),
            });
        }
        if reservation.prior() != prior {
            return Err(AuthorityError::WrongPrior {
                observed: prior,
                reservation: Box::new(reservation),
            });
        }
        let epoch = match ledger::transfer(store, stream, prior).await {
            Ok(epoch) => epoch,
            Err(cause) => {
                return Err(AuthorityError::Transfer {
                    prior,
                    reservation: Some(Box::new(reservation)),
                    cause,
                });
            }
        };
        let claim = match assigned.authority.confirm(reservation.clone(), epoch).await {
            Ok(claim) => claim,
            Err(cause) => {
                return Err(AuthorityError::Confirm {
                    epoch,
                    reservation: Box::new(reservation),
                    cause: SharedError::new(cause),
                });
            }
        };
        if &claim != reservation.target() || claim.epoch != epoch {
            return Err(AuthorityError::WrongClaim {
                reservation: Box::new(reservation),
                observed: Box::new(claim),
            });
        }
        let exact = Arc::new(claim);
        let continuity = Some(reservation.continuity(PeerHealth::new(Arc::clone(&exact))));
        let recovery = reservation.handoff().map(|handoff| handoff.recovery);
        Ok(Claim::Assigned(Box::new(AssignedClaim {
            exact,
            continuity,
            recovery,
        })))
    }

    pub(super) async fn admit(&self, claim: &mut Claim) -> Result<(), RunOf<A>> {
        let (
            Streams::Shared {
                mode: DurabilityMode::Assigned(assigned),
                ..
            },
            Claim::Assigned(claim),
        ) = (&self.family.streams, claim)
        else {
            return Ok(());
        };
        let read = assigned
            .authority
            .observe(&claim.exact)
            .await
            .map_err(|cause| {
                Run::Done(Resolution::Authority(AuthorityError::Observe(
                    SharedError::new(cause),
                )))
            })?;
        let observation = read.check(
            claim
                .continuity
                .take()
                .expect("the admitted claim owns its continuity"),
        );
        let definitive = observation.health.loss().is_some();
        claim.continuity = Some(observation.health);
        let restriction = observation.restriction;
        match restriction {
            LeaseLossRestriction::Admit => Ok(()),
            LeaseLossRestriction::Blocked { reason, authority } => {
                let definitive = definitive || matches!(reason, AdmissionRefusal::Retired);
                let result = Resolution::Authority(AuthorityError::Blocked { reason, authority });
                Err(if definitive {
                    Run::Drain(result)
                } else {
                    Run::Done(result)
                })
            }
        }
    }
}
