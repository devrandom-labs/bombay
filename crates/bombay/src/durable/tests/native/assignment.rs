//! Fixture placement owner for real assigned Entity calls.

use core::future::{Future, ready};
use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::durable::HostingEpoch;
use crate::durable::placement::{
    Affinity, Assignment, Assignments, AuthorityTime, AuthorityView, Candidacy, Candidate,
    Durability, FamilyPolicy, Holder, Ownership, PlacementClaim, PlacementMode, PlacementPolicy,
    PlacementRead, PlacementRequest, PlacementRow, ReplicationMode, Resources, SourceFreeze,
};
use crate::entity::EntityId;
use crate::ports::identity::{ProtocolName, RuntimeSessionId};

use super::{entity, namespace};

#[derive(Clone)]
pub(crate) struct Authority {
    owner: Arc<Mutex<Owner>>,
    pub(crate) holder: Holder,
}

#[derive(Clone)]
pub(crate) enum Gate {
    Open,
    Frozen(Holder),
    Unavailable,
}

struct Owner {
    row: PlacementRow,
    pending: Option<Assignment>,
    gate: Gate,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("the authority is for another entity")]
    Scope,
    #[error("another reservation is unresolved")]
    Pending,
    #[error("the authority refused candidacy: {0}")]
    Candidacy(String),
    #[error("the confirmation differs from the saved reservation")]
    Confirmation,
}

impl Authority {
    pub(crate) fn new(id: &str, runtime: &str, ownership: Ownership) -> Self {
        let row = PlacementRow {
            scope: namespace().placement(&entity(id)).expect("placement scope"),
            ownership,
            now: AuthorityTime(1),
        };
        Self {
            owner: Arc::new(Mutex::new(Owner {
                row,
                pending: None,
                gate: Gate::Open,
            })),
            holder: holder(runtime),
        }
    }

    pub(crate) fn replacement(&self, runtime: &str) -> Self {
        Self {
            owner: Arc::clone(&self.owner),
            holder: holder(runtime),
        }
    }

    pub(crate) fn gate(&self, gate: Gate) {
        self.owner.lock().expect("fixture authority").gate = gate;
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
        if saved.target().holder != self.holder {
            return Err(Refusal::Confirmation);
        }
        let installed = saved
            .clone()
            .confirm(epoch)
            .map_err(|_reserved| Refusal::Confirmation)?;
        owner.row.ownership = installed.ownership;
        owner.pending = None;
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
    fn reserve_checked(&self, id: &str) -> Result<Assignment, Refusal> {
        let mut owner = self.owner.lock().expect("fixture authority");
        let scope = namespace()
            .placement(&EntityId::new(id.to_owned()))
            .expect("placement scope");
        if owner.row.scope != scope {
            return Err(Refusal::Scope);
        }
        if owner.pending.is_some() {
            return Err(Refusal::Pending);
        }
        let protocol = ProtocolName::try_from(Box::<str>::from("wallet")).expect("family");
        let protocols = BTreeSet::from([protocol.clone()]);
        let resources = Resources {
            cpu_millis: 1,
            memory_bytes: 1,
        };
        let family = FamilyPolicy {
            protocol,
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
                holder: &self.holder,
                protocols: &protocols,
                durability: Durability::Durable,
                available: resources,
                occupants: &BTreeMap::new(),
            },
        };
        let row = &owner.row;
        let view = AuthorityView::Current {
            scope: &row.scope,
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
        let assignment = Assignment::new(&view, request, prior)
            .map_err(|cause| Refusal::Candidacy(format!("{cause:?}")))?;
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

impl Assignments<String> for Authority {
    type Error = Refusal;

    fn reserve(&self, id: &String) -> impl Future<Output = Result<Assignment, Refusal>> + Send {
        ready(self.reserve_checked(id))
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
    use crate::Application;
    use crate::actors::ActorExt;
    use crate::durable::placement::AdmissionRefusal;
    use crate::durable::{
        Answer, AuthorityError, DurableCall, DurableEntity, DurableProtocol, DurableRequest,
        Mnesis, Resolution, ResultOf, Retry, TransferError,
    };
    use core::sync::atomic::Ordering;
    use mnesis_inmemory::InMemoryStore;
    use mnesis_store::inbox::{AuthorityChange, CommandInbox, PolicyInbox};
    use mnesis_store::{RawEventStore, Store};

    use super::super::super::{Gate as WorkGate, Root};
    use super::super::inbox::{Acknowledgement, Fault, Observed};
    use super::super::{CHANGE, FIRST, WalletModel, command, offer};
    use super::*;

    type Port = Mnesis<Observed, WalletModel, Authority>;
    type Response = ResultOf<Observed, WalletModel, Authority>;

    #[derive(Clone, Copy)]
    struct Wallets;

    crate::topology! {
        topology {
            root: Root {}
            hosts { wallets: DurableProtocol<Port>; }
        }
    }

    fn request(id: u128) -> DurableRequest {
        DurableRequest::Execute {
            offer: offer(FIRST, id, CHANGE),
            retry: Retry::Once,
        }
    }

    fn answer(reply: Answer<DurableRequest, Response>) -> Response {
        let Answer::Outcome(reply) = reply else {
            panic!("native assigned outcome")
        };
        reply
    }

    async fn visit(port: Port) -> Response {
        let app = Application::with_topology(Root.stop_on_shutdown(), topology::Topology::new())
            .entities(Wallets, DurableEntity::new(port));
        let outcome = app
            .run_with(|live| async move {
                let result = answer(
                    live.entities(Wallets)
                        .entity("wallet".to_owned())
                        .call(&live, |reply| DurableCall::new(request(8), reply))
                        .await
                        .expect("assigned call"),
                );
                assert_eq!(live.shutdown(), Ok(()));
                result
            })
            .await
            .unwrap_or_else(|_| panic!("assigned application starts"));
        outcome
            .try_into_completed()
            .unwrap_or_else(|_| panic!("assigned call completes"))
            .output
    }

    #[tokio::test]
    async fn assigned_admission_checks_before_replay_and_again_after_preparation() {
        for gate in [Gate::Frozen(holder("next")), Gate::Unavailable] {
            let raw = InMemoryStore::new().into_store();
            let authority = Authority::new("wallet", "current", Ownership::Unassigned);
            authority.gate(gate.clone());
            let observed = Observed::new(raw);
            let counts = Arc::clone(&observed.counts);
            let model = WalletModel::default();
            let decisions = Arc::clone(&model.observe);
            let id = entity("wallet");
            let port = Mnesis::assigned(
                Store::new(observed),
                model,
                namespace(),
                authority.holder.clone(),
                authority,
            );
            port.advance(&id, FIRST, None).await.expect("window");
            let result = visit(port).await;
            assert!(matches!(
                result.result,
                Resolution::Authority(AuthorityError::Blocked {
                    reason: AdmissionRefusal::Frozen(_) | AdmissionRefusal::Authority,
                    ..
                })
            ));
            assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
            assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
            assert_eq!(decisions.decisions(), 0);
        }

        let raw = InMemoryStore::new().into_store();
        let authority = Authority::new("wallet", "current", Ownership::Unassigned);
        let mut observed = Observed::new(raw);
        let scans = WorkGate::closed();
        observed.scans = Some(Arc::clone(&scans));
        let counts = Arc::clone(&observed.counts);
        let model = WalletModel::default();
        let decisions = Arc::clone(&model.observe);
        let port = Mnesis::assigned(
            Store::new(observed),
            model,
            namespace(),
            authority.holder.clone(),
            authority.clone(),
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let (result, ()) = tokio::join!(visit(port), async {
            scans.entered(1).await;
            authority.time(11);
            scans.release.add_permits(1);
        });
        assert!(matches!(
            result.result,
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
        let port = Mnesis::assigned(
            Store::new(observed),
            WalletModel::default(),
            namespace(),
            authority.holder.clone(),
            authority.clone(),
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

        let result = visit(port).await;
        let Resolution::Authority(AuthorityError::Transfer {
            prior: Some(prior),
            reservation: Some(reservation),
            cause: TransferError::Uncertain(Fault::LostTransfer),
        }) = result.result
        else {
            panic!("the lost acknowledgement retains the exact pending reservation")
        };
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
            next.reserve(id.get()).await,
            Err(Refusal::Pending)
        ));
        assert!(matches!(
            alternate.reserve(id.get()).await,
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
        let (first, second) = tokio::join!(next.reserve(id.get()), alternate.reserve(id.get()));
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
        let port = Mnesis::assigned(
            Store::new(observed),
            WalletModel::default(),
            namespace(),
            holder("current"),
            authority,
        );
        port.advance(&entity("wallet"), FIRST, None)
            .await
            .expect("window");
        let result = visit(port).await;
        assert!(matches!(
            result.result,
            Resolution::Authority(AuthorityError::WrongTarget { .. })
        ));
        assert_eq!(counts.transfers.load(Ordering::Relaxed), 0);
        assert_eq!(counts.scans.load(Ordering::Relaxed), 0);
        assert_eq!(counts.submits.load(Ordering::Relaxed), 0);
        assert_eq!(result.offer.original(), command(CHANGE).original());
    }
}
