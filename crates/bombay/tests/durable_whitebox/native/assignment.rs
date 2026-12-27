//! Fixture placement owner for real assigned Entity calls.

use core::future::{Future, ready};
use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::durable::HostingEpoch;
use crate::durable::placement::{
    Affinity, Assignment, AssignmentRequest, Assignments, AuthorityTime, AuthorityView, Candidacy,
    Candidate, Durability, EligibilityRefusal, FamilyPolicy, Holder, Ownership, PlacementClaim,
    PlacementMode, PlacementPolicy, PlacementRead, PlacementRefusal, PlacementRequest,
    PlacementRow, PlacementScope, ReplicationMode, Resources, SourceFreeze,
};
use crate::entity::EntityId;
use crate::ports::identity::{ProtocolName, RuntimeSessionId, ScopedActorId};

use super::{entity, namespace};

#[derive(Clone)]
pub(crate) struct Authority {
    owner: Arc<Mutex<Owner>>,
    pub(crate) holder: Holder,
    target: Target,
}

#[derive(Clone, Copy)]
enum Target {
    Fixture,
    Live,
}

#[derive(Clone)]
pub(crate) enum Gate {
    Open,
    Frozen(Holder),
    Unavailable,
}

struct Owner {
    id: Box<[u8]>,
    protocol: ProtocolName,
    map: Option<ScopedActorId>,
    row: PlacementRow,
    pending: Option<Assignment>,
    reservations: usize,
    gate: Gate,
    candidate: Durability,
    returned: ReturnedReservation,
    after_confirmation: Option<ObservationChange>,
}

enum ReturnedReservation {
    Requested,
    OtherScope(PlacementScope),
    OtherFamily(ProtocolName),
}

enum ObservationChange {
    Gate(Gate),
    Clock(AuthorityTime),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("the authority is for another entity")]
    Scope,
    #[error("another reservation is unresolved")]
    Pending,
    #[error("the authority is unavailable")]
    Unavailable,
    #[error("the source is frozen for a different successor")]
    Frozen,
    #[error("a durable family requires a durable candidate")]
    Volatile,
    #[error("the authority refused candidacy: {0}")]
    Candidacy(String),
    #[error("the confirmation differs from the saved reservation")]
    Confirmation,
}

impl Authority {
    pub(crate) fn new(id: &str, runtime: &str, ownership: Ownership) -> Self {
        let scope = namespace().placement(&entity(id)).expect("placement scope");
        let protocol = ProtocolName::try_from(Box::<str>::from("wallet")).expect("family");
        Self::scoped(id.as_bytes(), scope, protocol, runtime, ownership)
    }

    pub(crate) fn scoped(
        id: &[u8],
        scope: PlacementScope,
        protocol: ProtocolName,
        runtime: &str,
        ownership: Ownership,
    ) -> Self {
        Self {
            owner: Arc::new(Mutex::new(Owner {
                id: id.into(),
                protocol,
                map: Some(scope.actor.clone()),
                row: PlacementRow {
                    scope,
                    ownership,
                    now: AuthorityTime(1),
                },
                pending: None,
                reservations: 0,
                gate: Gate::Open,
                candidate: Durability::Durable,
                returned: ReturnedReservation::Requested,
                after_confirmation: None,
            })),
            holder: holder(runtime),
            target: Target::Fixture,
        }
    }

    pub(crate) fn live(mut self) -> Self {
        self.target = Target::Live;
        self
    }

    pub(crate) fn replacement(&self, runtime: &str) -> Self {
        Self {
            owner: Arc::clone(&self.owner),
            holder: holder(runtime),
            target: self.target,
        }
    }

    pub(crate) fn gate(&self, gate: Gate) {
        self.owner.lock().expect("fixture authority").gate = gate;
    }

    pub(crate) fn installed_holder(&self) -> Option<Holder> {
        let owner = self.owner.lock().expect("fixture authority");
        match &owner.row.ownership {
            Ownership::Held(lease) => Some(lease.holder().clone()),
            Ownership::Unassigned | Ownership::Vacant(_) => None,
        }
    }

    fn after_confirmation(&self, change: ObservationChange) {
        self.owner
            .lock()
            .expect("fixture authority")
            .after_confirmation = Some(change);
    }

    pub(crate) fn time(&self, now: u64) {
        self.owner.lock().expect("fixture authority").row.now = AuthorityTime(now);
    }

    pub(crate) fn pending(&self) -> Option<Assignment> {
        self.owner
            .lock()
            .expect("fixture authority")
            .pending
            .clone()
    }

    fn confirm_pending(
        &self,
        offered: &Assignment,
        epoch: HostingEpoch,
    ) -> Result<PlacementClaim, Refusal> {
        let mut owner = self.owner.lock().expect("fixture authority");
        let saved = owner.pending.as_ref().ok_or(Refusal::Confirmation)?;
        if saved.target() != offered.target() || saved.prior() != offered.prior() {
            return Err(Refusal::Confirmation);
        }
        if matches!(self.target, Target::Fixture) && saved.target().holder != self.holder {
            return Err(Refusal::Confirmation);
        }
        let installed = saved
            .clone()
            .confirm(epoch)
            .map_err(|_reserved| Refusal::Confirmation)?;
        owner.row.ownership = installed.ownership;
        owner.pending = None;
        if matches!(&owner.gate, Gate::Frozen(target) if target == &installed.claim.holder) {
            owner.gate = Gate::Open;
        }
        match owner.after_confirmation.take() {
            Some(ObservationChange::Gate(gate)) => owner.gate = gate,
            Some(ObservationChange::Clock(now)) => owner.row.now = now,
            None => {}
        }
        Ok(installed.claim)
    }
}

pub(crate) fn holder(runtime: &str) -> Holder {
    Holder {
        node: "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            .parse()
            .expect("test node"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(runtime)).expect("runtime session"),
    }
}

impl Authority {
    fn reserve_checked<Id: AsRef<[u8]>>(
        &self,
        request: &AssignmentRequest<'_, Id>,
    ) -> Result<Assignment, Refusal> {
        let mut owner = self.owner.lock().expect("fixture authority");
        owner.reservations += 1;
        if owner.id.as_ref() != request.id.as_ref()
            || &owner.row.scope != request.scope
            || &owner.protocol != request.family
        {
            return Err(Refusal::Scope);
        }
        let holder = match self.target {
            Target::Fixture => &self.holder,
            Target::Live => request.holder,
        };
        if owner.pending.is_some() {
            return Err(Refusal::Pending);
        }
        match &owner.gate {
            Gate::Unavailable => return Err(Refusal::Unavailable),
            Gate::Frozen(successor) if successor != holder => return Err(Refusal::Frozen),
            Gate::Open | Gate::Frozen(_) => {}
        }
        let row = &owner.row;
        let (scope, protocol) = match &owner.returned {
            ReturnedReservation::Requested => (&row.scope, &owner.protocol),
            ReturnedReservation::OtherScope(other) => (other, &owner.protocol),
            ReturnedReservation::OtherFamily(other) => (&row.scope, other),
        };
        let protocols = BTreeSet::from([protocol.clone()]);
        let resources = Resources {
            cpu_millis: 1,
            memory_bytes: 1,
        };
        let family = FamilyPolicy {
            protocol: protocol.clone(),
            durability: Durability::Durable,
            resources,
            lease_term: NonZeroU64::new(10).expect("term"),
            replication: ReplicationMode::SingleWriter,
        };
        let policy = PlacementPolicy {
            mode: PlacementMode::Automatic,
            family: &family,
            affinity: Affinity::default(),
        };
        let candidacy = Candidacy {
            policy: &policy,
            candidate: Candidate {
                holder,
                protocols: &protocols,
                durability: owner.candidate,
                available: resources,
                occupants: &BTreeMap::new(),
            },
        };
        let view = AuthorityView::Current {
            scope,
            ownership: &row.ownership,
            now: row.now,
        };
        let prior = match &row.ownership {
            Ownership::Unassigned => None,
            Ownership::Vacant(epoch) => Some(*epoch),
            Ownership::Held(lease) => Some(lease.epoch()),
        };
        let predecessor;
        let request = match view.grant() {
            Ok(grant) => {
                predecessor = grant.into_claim();
                PlacementRequest::Supersede {
                    expected: &predecessor,
                    replacement: candidacy,
                }
            }
            Err(_) => PlacementRequest::Acquire(candidacy),
        };
        let assignment = Assignment::new(&view, request, prior).map_err(|cause| match cause {
            crate::durable::placement::AssignmentError::Authority(
                PlacementRefusal::Ineligible(EligibilityRefusal::Durability),
            ) => Refusal::Volatile,
            other => Refusal::Candidacy(format!("{other:?}")),
        })?;
        owner.pending = Some(assignment.clone());
        Ok(assignment)
    }

    fn read(&self, claim: &PlacementClaim) -> Result<PlacementRead, Refusal> {
        let owner = self.owner.lock().expect("fixture authority");
        let row = PlacementRow {
            scope: owner.row.scope.clone(),
            ownership: owner.row.ownership.clone(),
            now: owner.row.now,
        };
        match &owner.gate {
            Gate::Open => PlacementRead::open(row, claim.clone()).map_err(|_scope| Refusal::Scope),
            Gate::Frozen(target) => {
                let freeze = SourceFreeze::new(NonZeroU64::MIN, claim.clone(), target.clone())
                    .map_err(|_holder| Refusal::Scope)?;
                PlacementRead::frozen(row, freeze).map_err(|_scope| Refusal::Scope)
            }
            Gate::Unavailable => Ok(PlacementRead::unavailable()),
        }
    }
}

impl<Id: AsRef<[u8]> + Sync> Assignments<Id> for Authority {
    type Error = Refusal;

    fn placement(&self, id: &Id) -> Result<Option<ScopedActorId>, Refusal> {
        let owner = self.owner.lock().expect("fixture authority");
        if owner.id.as_ref() != id.as_ref() {
            return Err(Refusal::Scope);
        }
        Ok(owner.map.clone())
    }

    fn reserve(
        &self,
        request: AssignmentRequest<'_, Id>,
    ) -> impl Future<Output = Result<Assignment, Refusal>> + Send {
        ready(self.reserve_checked(&request))
    }

    fn observe(
        &self,
        claim: &PlacementClaim,
    ) -> impl Future<Output = Result<PlacementRead, Refusal>> + Send {
        ready(self.read(claim))
    }

    fn confirm(
        &self,
        assignment: Assignment,
        epoch: HostingEpoch,
    ) -> impl Future<Output = Result<PlacementClaim, Refusal>> + Send {
        ready(self.confirm_pending(&assignment, epoch))
    }
}

#[cfg(test)]
mod tests {
    use crate::durable::placement::AdmissionRefusal;
    use crate::durable::{AssignedKeys, AuthorityError, DurableRequest, Resolution, TransferError};
    use crate::entity::durable::{Answer, DurableCall, DurableEntity};
    use crate::entity::{DirectoryConfig, EntityCapacity, HostIdentity};
    use bombay_durable_drivers::memory::InMemoryStore;
    use core::sync::atomic::Ordering;
    use mnesis_store::inbox::{AuthorityChange, CommandInbox, PolicyInbox};
    use mnesis_store::{RawEventStore, Store};

    use super::super::super::{CallEntity, Gate as WorkGate, Live};
    use super::super::inbox::{Acknowledgement, Fault, Observed};
    use super::super::{CHANGE, FIRST, Observations, Wallet, WalletPort, assigned, execute, offer};
    use super::*;

    type Port = WalletPort<Observed, String, Authority>;
    type Response = Resolution<Wallet<String>>;

    fn request(id: u128, observe: &Arc<Observations>) -> DurableRequest<Wallet<String>> {
        execute(offer(FIRST, id, CHANGE), observe)
    }

    fn answer(reply: Answer<DurableRequest<Wallet<String>>, Response>) -> Response {
        let Answer::Outcome(reply) = reply else {
            panic!("native assigned outcome")
        };
        reply
    }

    async fn visit(port: Port, observe: &Arc<Observations>) -> Response {
        visit_on(port, Some(holder("current")), observe).await
    }

    async fn visit_on(port: Port, host: Option<Holder>, observe: &Arc<Observations>) -> Response {
        let identity = host.map(|holder| HostIdentity {
            deployment: namespace()
                .placement(&entity("wallet"))
                .expect("host deployment")
                .deployment,
            holder,
        });
        let live = Live::start_family(
            DurableEntity::new(port),
            DirectoryConfig::default(),
            EntityCapacity::standard(),
            identity,
        )
        .await;
        let result = answer(
            live.family()
                .entity("wallet".to_owned())
                .call(&live, |reply| DurableCall::new(request(8, observe), reply))
                .await
                .expect("assigned call"),
        );
        live.shut_down().await;
        result
    }

    async fn reserve_fixture(
        authority: &Authority,
        id: &EntityId<String>,
    ) -> Result<Assignment, Refusal> {
        let scope = namespace().placement(id).expect("placement scope");
        let family = ProtocolName::try_from(Box::<str>::from("wallet")).expect("family");
        authority
            .reserve(AssignmentRequest {
                id: id.get(),
                scope: &scope,
                family: &family,
                holder: &authority.holder,
            })
            .await
    }

    #[tokio::test]
    async fn assigned_admission_checks_before_replay_and_again_after_preparation() {
        for gate in [Gate::Frozen(holder("next")), Gate::Unavailable] {
            let raw = InMemoryStore::new().into_store();
            let authority = Authority::new("wallet", "current", Ownership::Unassigned);
            authority.after_confirmation(ObservationChange::Gate(gate));
            let observed = Observed::new(raw);
            let counts = Arc::clone(&observed.counts);
            let decisions = Arc::<Observations>::default();
            let id = entity("wallet");
            let port = assigned(
                Store::new(observed),
                namespace(),
                authority,
                AssignedKeys::Shared,
            );
            port.advance(&id, FIRST, None).await.expect("window");
            let result = visit(port, &decisions).await;
            assert!(matches!(
                result,
                Resolution::Authority(AuthorityError::Blocked {
                    reason: AdmissionRefusal::Frozen(_) | AdmissionRefusal::Authority,
                    ..
                })
            ));
            assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
            assert_eq!(counts.transfers.load(Ordering::Relaxed), 1);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
            assert_eq!(decisions.decisions(), 0);
        }

        let raw = InMemoryStore::new().into_store();
        let authority = Authority::new("wallet", "current", Ownership::Unassigned);
        let mut observed = Observed::new(raw);
        let scans = WorkGate::closed();
        observed.scans = Some(Arc::clone(&scans));
        let counts = Arc::clone(&observed.counts);
        let decisions = Arc::<Observations>::default();
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority.clone(),
            AssignedKeys::Shared,
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let (result, ()) = tokio::join!(visit(port, &decisions), async {
            scans.entered(1).await;
            authority.time(11);
            scans.release.add_permits(1);
        });
        assert!(matches!(
            result,
            Resolution::Authority(AuthorityError::Blocked {
                reason: AdmissionRefusal::LeaseEnded,
                authority: Err(crate::durable::placement::FenceRefusal::Expired {
                    at: AuthorityTime(11)
                }),
            })
        ));
        assert_eq!(counts.scans.load(Ordering::Relaxed), 1);
        assert_eq!(decisions.decisions(), 1);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn the_owner_refuses_unavailable_frozen_or_volatile_candidates_before_transfer() {
        for denial in [Refusal::Unavailable, Refusal::Frozen, Refusal::Volatile] {
            let raw = InMemoryStore::new().into_store();
            let authority = Authority::new("wallet", "current", Ownership::Unassigned);
            match denial {
                Refusal::Unavailable => authority.gate(Gate::Unavailable),
                Refusal::Frozen => authority.gate(Gate::Frozen(holder("next"))),
                Refusal::Volatile => {
                    authority.owner.lock().expect("fixture authority").candidate =
                        Durability::Volatile;
                }
                _ => panic!("unexpected denial fixture"),
            }
            let observed = Observed::new(raw.clone());
            let counts = Arc::clone(&observed.counts);
            let decisions = Arc::<Observations>::default();
            let port = assigned(
                Store::new(observed),
                namespace(),
                authority.clone(),
                AssignedKeys::Shared,
            );
            let id = entity("wallet");
            port.advance(&id, FIRST, None).await.expect("window");
            let result = visit(port, &decisions).await;
            let Resolution::Authority(AuthorityError::Reserve(actual)) = result else {
                panic!("the reservation owner must deny before native transfer");
            };
            let actual = actual
                .downcast_ref::<Refusal>()
                .expect("the reservation owner's own refusal");
            assert_eq!(
                core::mem::discriminant(actual),
                core::mem::discriminant(&denial)
            );
            assert_eq!(counts.transfers.load(Ordering::Relaxed), 0);
            assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
            assert_eq!(decisions.decisions(), 0);
            assert!(authority.pending().is_none());
            assert!(
                raw.raw()
                    .read_policy(&namespace().stream(&id), None)
                    .await
                    .expect("native point")
                    .epoch
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn the_first_observation_cannot_regress_the_confirmed_reservation_clock() {
        let observed = Observed::new(InMemoryStore::new().into_store());
        let counts = Arc::clone(&observed.counts);
        let authority = Authority::new("wallet", "current", Ownership::Unassigned);
        authority.time(100);
        authority.after_confirmation(ObservationChange::Clock(AuthorityTime(99)));
        let decisions = Arc::<Observations>::default();
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority,
            AssignedKeys::Shared,
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let result = visit(port, &decisions).await;
        assert!(matches!(
            result,
            Resolution::Authority(AuthorityError::Blocked {
                reason: AdmissionRefusal::AuthorityRegression,
                authority: Ok(()),
            })
        ));
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 1);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(decisions.decisions(), 0);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn the_owner_can_authorize_the_named_successor_while_the_old_source_is_frozen() {
        let raw = InMemoryStore::new().into_store();
        let id = entity("wallet");
        let stream = namespace().stream(&id);
        let first = NonZeroU64::MIN;
        assert_eq!(
            raw.raw()
                .transfer_authority(&stream, None)
                .await
                .expect("old inbox owner"),
            AuthorityChange::Advanced(first)
        );
        let source = Ownership::Held(crate::durable::placement::Lease::from_stored(
            holder("old"),
            HostingEpoch::new(first),
            first.saturating_add(10),
        ));
        let authority = Authority::new("wallet", "next", source);
        authority.gate(Gate::Frozen(authority.holder.clone()));
        let observed = Observed::new(raw.clone());
        let counts = Arc::clone(&observed.counts);
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority,
            AssignedKeys::Shared,
        );
        let window = crate::domain::durable::Horizon::new(stream.as_bytes(), FIRST, None)
            .expect("prior horizon");
        assert!(matches!(
            raw.raw()
                .compare_policy(&stream, None, crate::durable::ledger::encode(&window))
                .await
                .expect("prior policy"),
            mnesis_store::inbox::PolicyChange::Applied(_)
        ));
        assert!(matches!(
            visit_on(port, Some(holder("next")), &Arc::default()).await,
            Resolution::Committed { .. }
        ));
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 1);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 1);
        let point = raw
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("successor head");
        assert_eq!(point.epoch, NonZeroU64::new(2));
        assert_eq!(point.head, Some(mnesis::Version::INITIAL));
    }

    #[tokio::test]
    async fn lost_transfer_keeps_exact_reservation_and_owner_controls_replacement() {
        let raw = InMemoryStore::new().into_store();
        let id = entity("wallet");
        let stream = namespace().stream(&id);
        let mut observed = Observed::new(raw.clone());
        observed.transfer_reply = Acknowledgement::Lost;
        let counts = Arc::clone(&observed.counts);
        let fifth = HostingEpoch::new(NonZeroU64::new(5).expect("fifth epoch"));
        let sixth = fifth.checked_next().expect("successor");
        let authority = Authority::new("wallet", "sixth", Ownership::Vacant(fifth));
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority.clone(),
            AssignedKeys::Shared,
        );
        port.advance(&id, FIRST, None).await.expect("window");
        let mut previous = None;
        for epoch in 1..=5 {
            let next = NonZeroU64::new(epoch).expect("fixture epoch");
            assert_eq!(
                raw.raw()
                    .transfer_authority(&stream, previous)
                    .await
                    .expect("seed a prior epoch"),
                AuthorityChange::Advanced(next)
            );
            previous = Some(next);
        }

        let result = visit_on(port, Some(holder("sixth")), &Arc::default()).await;
        let Resolution::Authority(AuthorityError::Transfer {
            prior: Some(prior),
            reservation: Some(reservation),
            cause: TransferError::Uncertain(cause),
        }) = result
        else {
            panic!("the lost acknowledgement retains the exact pending reservation")
        };
        assert!(matches!(cause.downcast_ref(), Some(Fault::LostTransfer)));
        assert_eq!(prior, fifth);
        assert_eq!(reservation.target().epoch, sixth);
        assert_eq!(reservation.target().holder, authority.holder);
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 1);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
        let store_read = raw
            .raw()
            .read_policy(&stream, None)
            .await
            .expect("observe the committed transfer");
        assert_eq!(store_read.epoch, Some(sixth.get()));

        let next = authority.replacement("next");
        let alternate = authority.replacement("alternate");
        assert!(matches!(
            reserve_fixture(&next, &id).await,
            Err(Refusal::Pending)
        ));
        assert!(matches!(
            reserve_fixture(&alternate, &id).await,
            Err(Refusal::Pending)
        ));
        let pending = authority
            .pending()
            .expect("owning controller retained reservation");
        assert_eq!(pending.target(), reservation.target());
        assert_eq!(
            authority
                .confirm_pending(&pending, sixth)
                .expect("reconcile exact claim"),
            *reservation.target()
        );
        let (first, second) = tokio::join!(
            reserve_fixture(&next, &id),
            reserve_fixture(&alternate, &id)
        );
        assert!(matches!(
            (first, second),
            (Ok(_), Err(Refusal::Pending)) | (Err(Refusal::Pending), Ok(_))
        ));
    }

    #[tokio::test]
    async fn the_injected_holder_must_match_the_authenticated_runtime() {
        let raw = InMemoryStore::new().into_store();
        let observed = Observed::new(raw);
        let counts = Arc::clone(&observed.counts);
        let authority = Authority::new("wallet", "another-runtime", Ownership::Unassigned);
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority,
            AssignedKeys::Shared,
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let result = visit(port, &Arc::default()).await;
        assert!(matches!(
            result,
            Resolution::Authority(AuthorityError::WrongTarget { .. })
        ));
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 0);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn unbound_assigned_execute_cannot_obtain_a_writer() {
        let observed = Observed::new(InMemoryStore::new().into_store());
        let counts = Arc::clone(&observed.counts);
        let authority = Authority::new("wallet", "current", Ownership::Unassigned).live();
        let port = assigned(
            Store::new(observed),
            namespace(),
            authority.clone(),
            AssignedKeys::Shared,
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let outcome = visit_on(port, None, &Arc::default()).await;
        assert!(matches!(
            outcome,
            Resolution::Authority(AuthorityError::MissingHostIdentity)
        ));
        assert_eq!(counts.reads.load(Ordering::Relaxed), 1);
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 0);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
        assert!(authority.pending().is_none());
    }

    #[tokio::test]
    async fn a_reservation_for_another_scope_family_or_prior_cannot_transfer() {
        let namespace = namespace();
        let id = entity("wallet");
        let scope = namespace.placement(&id).expect("requested scope");
        let other_scope = namespace
            .placement(&entity("other"))
            .expect("another scope");
        let other_family =
            ProtocolName::try_from(Box::<str>::from("other-family")).expect("another family");
        let prior = HostingEpoch::new(NonZeroU64::MIN);
        for returned in [
            ReturnedReservation::OtherScope(other_scope.clone()),
            ReturnedReservation::OtherFamily(other_family.clone()),
            ReturnedReservation::Requested,
        ] {
            let ownership = match &returned {
                ReturnedReservation::Requested => Ownership::Vacant(prior),
                ReturnedReservation::OtherScope(_) | ReturnedReservation::OtherFamily(_) => {
                    Ownership::Unassigned
                }
            };
            let authority = Authority::new("wallet", "current", ownership);
            authority.owner.lock().expect("fixture authority").returned = returned;
            let raw = InMemoryStore::new().into_store();
            let observed = Observed::new(raw.clone());
            let counts = Arc::clone(&observed.counts);
            let port = assigned(
                Store::new(observed),
                namespace.clone(),
                authority.clone(),
                AssignedKeys::Shared,
            );
            port.advance(&id, FIRST, None).await.expect("window");
            let result = visit(port, &Arc::default()).await;
            let pending = authority
                .pending()
                .expect("the owner returned a reservation");
            match result {
                Resolution::Authority(AuthorityError::WrongScope {
                    expected,
                    reservation,
                }) => {
                    assert_eq!(expected, scope);
                    assert_eq!(reservation.target().scope, other_scope);
                    assert_eq!(reservation.target(), pending.target());
                }
                Resolution::Authority(AuthorityError::WrongFamily {
                    expected,
                    reservation,
                }) => {
                    assert_eq!(expected.as_str(), "wallet");
                    assert_eq!(reservation.family(), &other_family);
                    assert_eq!(reservation.target(), pending.target());
                }
                Resolution::Authority(AuthorityError::WrongPrior {
                    observed,
                    reservation,
                }) => {
                    assert_eq!(observed, None);
                    assert_eq!(reservation.prior(), Some(prior));
                    assert_eq!(reservation.target(), pending.target());
                }
                _ => panic!("the native port must preserve the invalid reservation evidence"),
            }
            assert_eq!(counts.transfers.load(Ordering::Relaxed), 0);
            assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
            assert!(
                raw.raw()
                    .read_policy(&namespace.stream(&id), None)
                    .await
                    .expect("unwritten native point")
                    .epoch
                    .is_none()
            );
        }
    }
}

#[cfg(test)]
mod binary {
    use bombay_durable_drivers::memory::InMemoryStore;
    use core::sync::atomic::Ordering;
    use mnesis::Version;
    use mnesis_store::bytes::Bytes;
    use mnesis_store::inbox::PolicyInbox;
    use mnesis_store::{PendingBatch, RawEventStore, Store, StreamKey, pending_envelope};

    use crate::durable::{Accepted, AssignedKeys, Resolution};
    use crate::entity::durable::{Answer, DurableCall, DurableEntity};
    use crate::entity::{DirectoryConfig, EntityCapacity, HostIdentity};

    use super::super::super::{CallEntity, Counter, Live};
    use super::super::inbox::Observed;
    use super::super::{CHANGE, FIRST, WalletPort, assigned, command, execute};
    use super::*;

    #[tokio::test]
    async fn assigned_binary_stream_keeps_native_key_and_writes_under_the_mapped_placement() {
        let raw = InMemoryStore::new().into_store();
        let observed = Observed::new(raw.clone());
        let counts = Arc::clone(&observed.counts);
        let namespace = namespace();
        let stream = StreamKey::from_slice(b"binary/\xff\x00wallet");
        let id = EntityId::new(stream.clone());
        let scope = namespace
            .placement(&entity("registered-row"))
            .expect("trusted mapped actor");
        let family = ProtocolName::try_from(Box::<str>::from("wallet")).expect("family");
        let authority = Authority::scoped(
            stream.as_bytes(),
            scope.clone(),
            family,
            "unused",
            Ownership::Unassigned,
        )
        .live();
        let port: WalletPort<Observed, StreamKey, Authority> = assigned(
            Store::new(observed),
            namespace,
            authority.clone(),
            AssignedKeys::Existing,
        );
        port.advance(&id, FIRST, None)
            .await
            .expect("initialize native scope");
        let first = pending_envelope(Version::INITIAL)
            .event_type("increment")
            .payload(Bytes::from_static(b"1"))
            .build()
            .expect("native event");
        let _original = raw
            .raw()
            .append(&stream, None, PendingBatch::of(&first))
            .await
            .expect("existing binary history");
        let host = HostIdentity {
            deployment: scope.deployment.clone(),
            holder: holder("native-binary"),
        };
        let live = Live::start_family(
            DurableEntity::new(port),
            DirectoryConfig::default(),
            EntityCapacity::standard(),
            Some(host.clone()),
        )
        .await;
        let result = live
            .family()
            .entity(stream.clone())
            .call(&live, |reply| {
                DurableCall::new(execute(command(CHANGE), &Arc::default()), reply)
            })
            .await
            .expect("native binary write");
        let Answer::Outcome(Resolution::Committed {
            accepted,
            version,
            receipt_check: Ok(()),
        }) = result
        else {
            panic!("the binary-keyed write commits")
        };
        assert_eq!(version, Version::new(2));
        assert_eq!(accepted, Accepted::Changed(Counter(2)));
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 1);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 1);
        {
            let owner = authority.owner.lock().expect("confirmed owner");
            assert!(
                matches!(&owner.row.ownership, Ownership::Held(lease) if lease.holder() == &host.holder)
            );
            assert_eq!(&owner.row.scope, &scope);
        }
        assert_eq!(
            raw.raw()
                .read_policy(&stream, None)
                .await
                .expect("exact native head")
                .head,
            Version::new(2)
        );
        live.shut_down().await;
    }
}
