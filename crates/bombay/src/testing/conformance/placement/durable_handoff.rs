//! Live `Mnesis` + `PolicyInbox` (`StoreConfig::assigned`) durable handoff law
//! sharing one [`ReferencePlacementAuthority`] (`PLACE-07`).

use core::convert::Infallible;
use core::time::Duration;
use std::sync::Arc;

use mnesis::{AggregateState, DomainEvent, Events, Handle};
use mnesis_store::{JsonCodec, Store};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle as TokioHandle;
use tokio::time::Instant;

use crate::address::ApplicationAddresses;
use crate::application::MailboxCapacity;
use crate::durable::family_port::{FamilyHandle, HostedFamily};
use crate::durable::mnesis_port::Mnesis;
use crate::durable::{
    AssignedKeys, AuthorityError, DurableStoreBackend, Entities, EntityError, EntityRef, Namespace,
    Resolution, StoreConfig,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{
    DirectoryConfig, EntityCapacity, EntityHost, EntityId, HostIdentity, InstalledEntityFamily,
};
use crate::ports::identity::{
    DeploymentId, PrincipalAid, ProtocolName, RuntimeSessionId, TenantId,
};
use crate::ports::placement::{
    Holder, MemberEligibility, PlacementAuthorityPort, PlacementEpochFence,
};
use crate::terminal::{
    ActorFailureAssessment, RetiredFamily, RetirementAssessment, ShutdownReport,
};
use crate::topology::AppSpaces;

use super::faults::PlacementFaultError;
use super::reference::ReferencePlacementAuthority;
use super::{PlacementConformanceFailure, PlacementLaw};

/// Longest both hosts may take to retire.
const RETIREMENT_PATIENCE: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, DomainEvent)]
enum HandoffEvent {
    Credited(u64),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
struct HandoffState {
    balance: u64,
    applied: u64,
}

impl AggregateState for HandoffState {
    type Event = HandoffEvent;

    fn initial() -> Self {
        Self::default()
    }

    fn apply(self, event: &HandoffEvent) -> Self {
        match event {
            HandoffEvent::Credited(amount) => Self {
                balance: self.balance.saturating_add(*amount),
                applied: self.applied.saturating_add(1),
            },
        }
    }
}

#[mnesis::aggregate(state = HandoffState, error = Infallible, id = String)]
struct HandoffAccount;

struct Credit(u64);

impl Handle<Credit> for HandoffAccount {
    fn handle(
        _state: &HandoffState,
        Credit(amount): Credit,
    ) -> Result<Option<Events<HandoffEvent>>, Infallible> {
        Ok(Some(Events::new(HandoffEvent::Credited(amount))))
    }
}

fn violated(
    detail: impl Into<String>,
) -> PlacementConformanceFailure<Infallible, PlacementFaultError<Infallible>> {
    PlacementConformanceFailure::InvariantViolated {
        law: PlacementLaw::Place07DurableWriteFenceHandoff,
        detail: detail.into(),
    }
}

fn handoff_namespace()
-> Result<Namespace, PlacementConformanceFailure<Infallible, PlacementFaultError<Infallible>>> {
    let deployment = DeploymentId::try_from(Box::<str>::from("place-07-durable-dep"))
        .map_err(|err| violated(format!("deployment parse failed: {err:?}")))?;
    let tenant = TenantId::try_from(Box::<str>::from("place-07-durable-tenant"))
        .map_err(|err| violated(format!("tenant parse failed: {err:?}")))?;
    let controller: PrincipalAid = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        .parse()
        .map_err(|err| violated(format!("controller AID parse failed: {err:?}")))?;
    let family = ProtocolName::try_from(Box::<str>::from("HandoffAccount"))
        .map_err(|err| violated(format!("family protocol parse failed: {err:?}")))?;
    Ok(Namespace::new(deployment, tenant, family, controller))
}

fn handoff_holder(
    aid: &str,
    session: &str,
) -> Result<Holder, PlacementConformanceFailure<Infallible, PlacementFaultError<Infallible>>> {
    Ok(Holder {
        node: aid
            .parse()
            .map_err(|err| violated(format!("node AID parse failed: {err:?}")))?,
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session))
            .map_err(|err| violated(format!("session parse failed: {err:?}")))?,
    })
}

fn install_family<Backend: DurableStoreBackend>(
    port: &Mnesis<Backend, HandoffAccount, JsonCodec, ReferencePlacementAuthority>,
    namespace: &Namespace,
    holder: Holder,
    allocations: &ApplicationAddresses,
    executor: &TokioHandle,
) -> InstalledEntityFamily<
    DurableEntity<Mnesis<Backend, HandoffAccount, JsonCodec, ReferencePlacementAuthority>>,
> {
    let host = EntityHost {
        allocations: allocations.clone(),
        executor: executor.clone(),
        mailbox_capacity: MailboxCapacity::default(),
        identity: Some(Arc::new(HostIdentity {
            deployment: namespace.deployment().clone(),
            holder,
        })),
    };
    InstalledEntityFamily::install(
        DurableEntity::new(port.clone()),
        DirectoryConfig::default(),
        EntityCapacity::standard(),
        Arc::new(AppSpaces::default()),
        &host,
    )
}

/// Verify end-to-end `PLACE-07` durable write-fence handoff over a live
/// `Mnesis` + `PolicyInbox` (`StoreConfig::assigned`) sharing one
/// [`ReferencePlacementAuthority`] across both `Assignments<String>` and
/// `PlacementAuthorityPort`.
///
/// # Errors
/// Returns [`PlacementConformanceFailure`] if any epoch handoff, observation,
/// stale-writer rejection, or retirement invariant fails.
pub async fn run_placement_durable_handoff_law<Backend: DurableStoreBackend>(
    backend: Backend,
) -> Result<(), PlacementConformanceFailure<Infallible, PlacementFaultError<Infallible>>> {
    let executor = TokioHandle::try_current()
        .map_err(|err| violated(format!("durable handoff requires a Tokio runtime: {err}")))?;
    let namespace = handoff_namespace()?;
    let entity_id = String::from("place-07-live-account");
    let entity_key = EntityId::new(entity_id.clone());
    let scope = namespace
        .placement(&entity_key)
        .map_err(|err| violated(format!("namespace placement scope failed: {err:?}")))?;
    let holder_a = handoff_holder("EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "durable-a")?;
    let holder_b = handoff_holder("EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", "durable-b")?;

    let authority = ReferencePlacementAuthority::standard();
    for holder in [&holder_a, &holder_b] {
        authority
            .membership()
            .set_member(
                namespace.deployment().clone(),
                holder.clone(),
                MemberEligibility::Eligible,
            )
            .map_err(|err| violated(format!("membership registration failed: {err}")))?;
    }

    let store = Store::new(backend);
    let configured = StoreConfig::new(store)
        .assigned(namespace.clone(), authority.clone(), AssignedKeys::Shared)
        .configure();

    let alloc_a = ApplicationAddresses::new();
    let alloc_b = ApplicationAddresses::new();
    let port_a = Mnesis::<Backend, HandoffAccount, JsonCodec, ReferencePlacementAuthority>::hosted(
        Arc::clone(&configured.family),
    );
    let port_b = Mnesis::<Backend, HandoffAccount, JsonCodec, ReferencePlacementAuthority>::hosted(
        Arc::clone(&configured.family),
    );
    let family_a = install_family(&port_a, &namespace, holder_a.clone(), &alloc_a, &executor);
    let family_b = install_family(&port_b, &namespace, holder_b.clone(), &alloc_b, &executor);

    let ref_a = Entities::<HandoffAccount>::new(FamilyHandle::new(HostedFamily::new(
        family_a.entities(),
        port_a,
        alloc_a,
    )))
    .get(entity_id.clone());
    let ref_b = Entities::<HandoffAccount>::new(FamilyHandle::new(HostedFamily::new(
        family_b.entities(),
        port_b,
        alloc_b,
    )))
    .get(entity_id);

    let outcome =
        exercise_live_handoff(&authority, &scope, &[&holder_a, &holder_b], &ref_a, &ref_b).await;

    drop(ref_b);
    drop(ref_a);
    let deadline = Instant::now() + RETIREMENT_PATIENCE;
    let retired_b = family_b.retire(deadline).await;
    let retired_a = family_a.retire(deadline).await;
    drop(configured);

    outcome?;
    let report = ShutdownReport::new(Vec::new()).with_families(vec![
        RetiredFamily::new::<HandoffAccount, String>("place-07-live-b", retired_b),
        RetiredFamily::new::<HandoffAccount, String>("place-07-live-a", retired_a),
    ]);
    let assessment = report.assessment();
    if assessment.retirement() != RetirementAssessment::Established
        || assessment.failures() != ActorFailureAssessment::NoFailuresFound
    {
        return Err(violated(format!(
            "durable handoff family shutdown was not clean: {assessment:?}"
        )));
    }
    Ok(())
}

async fn exercise_live_handoff(
    authority: &ReferencePlacementAuthority,
    scope: &crate::ports::placement::PlacementScope,
    holders: &[&Holder; 2],
    ref_a: &EntityRef<HandoffAccount>,
    ref_b: &EntityRef<HandoffAccount>,
) -> Result<(), PlacementConformanceFailure<Infallible, PlacementFaultError<Infallible>>> {
    let holder_a = holders[0];
    let holder_b = holders[1];
    let _ = ref_a
        .handle(Credit(10))
        .await
        .map_err(|err| violated(format!("host A Credit(10) failed: {err:?}")))?;
    let epoch_a = ref_a
        .hosting_epoch()
        .await
        .map_err(|err| violated(format!("host A epoch read failed: {err:?}")))?
        .ok_or_else(|| violated("host A missing hosting epoch"))?;

    // Same authority observed via PlacementAuthorityPort sees host A at epoch_a.
    let read_a = authority
        .observe(scope)
        .await
        .map_err(|err| PlacementConformanceFailure::Port(Box::new(err)))?;
    read_a
        .check_admission(scope, holder_a, PlacementEpochFence::Exact(epoch_a))
        .map_err(|refusal| {
            violated(format!(
                "PlacementAuthorityPort::observe disagreed with Assignments after host A write: {refusal:?}"
            ))
        })?;

    // Host B supersedes host A in lockstep across ReferencePlacementAuthority and PolicyInbox.
    let _ = ref_b
        .handle(Credit(20))
        .await
        .map_err(|err| violated(format!("host B Credit(20) failed: {err:?}")))?;
    let epoch_b = ref_b
        .hosting_epoch()
        .await
        .map_err(|err| violated(format!("host B epoch read failed: {err:?}")))?
        .ok_or_else(|| violated("host B missing hosting epoch"))?;
    if epoch_b <= epoch_a {
        return Err(violated(format!(
            "host B epoch did not advance: {epoch_b:?} <= {epoch_a:?}"
        )));
    }
    let read_b = authority
        .observe(scope)
        .await
        .map_err(|err| PlacementConformanceFailure::Port(Box::new(err)))?;
    read_b
        .check_admission(scope, holder_b, PlacementEpochFence::Exact(epoch_b))
        .map_err(|refusal| {
            violated(format!(
                "PlacementAuthorityPort::observe disagreed with Assignments after host B handoff: {refusal:?}"
            ))
        })?;

    // Stale host A write must be rejected (blocked or stale authority) with zero state mutation.
    let stale_attempt = ref_a.handle(Credit(30)).await;
    let rejected_stale = matches!(
        stale_attempt,
        Err(EntityError::Store(resolution))
            if matches!(
                resolution.as_ref(),
                Resolution::Authority(
                    AuthorityError::Blocked { .. } | AuthorityError::Stale { .. }
                )
            )
    );
    if !rejected_stale {
        return Err(violated(
            "stale host A write was not rejected with AuthorityError::Blocked or AuthorityError::Stale",
        ));
    }

    let state_b = ref_b
        .state()
        .await
        .map_err(|err| violated(format!("host B state read failed: {err:?}")))?;
    if state_b
        != (HandoffState {
            balance: 30,
            applied: 2,
        })
    {
        return Err(violated(format!(
            "stale write mutated durable state: expected (30, 2), observed {state_b:?}"
        )));
    }
    Ok(())
}
