//! Revocation of topic authority: node-wide (`B11`) and per topic (`B18`).

use core::num::NonZeroUsize;
use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use tokio::task::JoinHandle;

use super::super::mesh::{
    Mesh, MeshCloseError, MeshIdentity, TopicSubscriberEvictionReport, check_request_floors,
};
use super::{TopicLifecycleRegistry, TopicRegistrationError, TopicRevocationTarget, reap_finished};
use crate::domain::auth::{EvidenceClaims, RevocationFloors};
use crate::ports::identity::{
    AuthorityRevision, AuthorizationDenial, AuthorizationRefusal, CallerSession, PrincipalAid,
    ProofEvidence, RevocationFloorState,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName};

/// Subscriber floors one topic keeps before they saturate.
const FLOORS_PER_TOPIC: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
/// Topics that get floors of their own.
const TOPICS_WITH_OWN_FLOORS: usize = 256;
/// Most recent remote subscriber admissions one node remembers.
const ADMITTED_REMOTE_SUBSCRIBERS: usize = 4_096;

/// One subscriber's authority on one topic.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct TopicSubscriberKey {
    topic: TopicName,
    subscriber: PrincipalAid,
}

impl TopicSubscriberKey {
    fn new(topic: &TopicName, subscriber: &PrincipalAid) -> Self {
        Self {
            topic: topic.clone(),
            subscriber: subscriber.clone(),
        }
    }
}

/// Subscriber floors kept apart per topic, so churn on one topic can saturate only
/// that topic.
///
/// A topic keeps its floors for as long as the node runs. Topics first revoked on
/// after [`TOPICS_WITH_OWN_FLOORS`] others share one last set of floors, which can
/// saturate for all of them but never for a topic with its own.
pub(crate) struct TopicSubscriberFloors {
    own: BTreeMap<TopicName, RevocationFloors<PrincipalAid>>,
    shared: RevocationFloors<TopicSubscriberKey>,
}

impl TopicSubscriberFloors {
    pub(super) const fn new() -> Self {
        Self {
            own: BTreeMap::new(),
            shared: RevocationFloors::new(FLOORS_PER_TOPIC),
        }
    }

    fn raise(
        &mut self,
        topic: &TopicName,
        subscriber: &PrincipalAid,
        minimum: AuthorityRevision,
    ) -> AuthorityRevision {
        // A zero floor revokes nothing, so it must not use up a topic's place.
        if self.own.len() < TOPICS_WITH_OWN_FLOORS
            && !minimum.is_zero()
            && !self.own.contains_key(topic)
        {
            self.own
                .insert(topic.clone(), RevocationFloors::new(FLOORS_PER_TOPIC));
        }
        match self.own.get_mut(topic) {
            Some(floors) => floors.raise(subscriber.clone(), minimum),
            None => self
                .shared
                .raise(TopicSubscriberKey::new(topic, subscriber), minimum),
        }
    }

    fn state(&self, topic: &TopicName) -> RevocationFloorState {
        self.own
            .get(topic)
            .map_or_else(|| self.shared.state(), RevocationFloors::state)
    }

    pub(super) fn check_local(
        &self,
        authority: &TopicAuthorityRequest,
    ) -> Result<(), TopicRegistrationError> {
        match self.own.get(&authority.topic) {
            Some(floors) => check_handle_floors(authority, floors, PrincipalAid::clone),
            None => check_handle_floors(authority, &self.shared, |principal| {
                TopicSubscriberKey::new(&authority.topic, principal)
            }),
        }
        .map_err(TopicRegistrationError::Revoked)
    }

    fn check_remote(
        &self,
        topic: &TopicName,
        claims: &EvidenceClaims,
    ) -> Result<(), AuthorizationDenial> {
        match self.own.get(topic) {
            Some(floors) => check_admission_floors(claims, floors, PrincipalAid::clone),
            None => check_admission_floors(claims, &self.shared, |principal| {
                TopicSubscriberKey::new(topic, principal)
            }),
        }
        .map_err(|_stale| AuthorizationDenial::Forbidden)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct RemoteSubscriberKey {
    topic: TopicName,
    session: CallerSession,
}

struct RemoteSubscriberAdmission {
    claims: Arc<EvidenceClaims>,
    order: u64,
}

/// Remote runtime sessions admitted per topic, with the evidence that admitted
/// them. At capacity the oldest admission is forgotten. The floors decide what is
/// refused, so forgetting an admission never restores access.
#[derive(Default)]
pub(crate) struct RemoteTopicSubscribers {
    admitted: BTreeMap<RemoteSubscriberKey, RemoteSubscriberAdmission>,
    next_order: u64,
}

impl RemoteTopicSubscribers {
    fn remember(
        &mut self,
        topic: &TopicName,
        session: &CallerSession,
        claims: &Arc<EvidenceClaims>,
    ) {
        let key = RemoteSubscriberKey {
            topic: topic.clone(),
            session: session.clone(),
        };
        if self.admitted.len() >= ADMITTED_REMOTE_SUBSCRIBERS && !self.admitted.contains_key(&key) {
            let oldest = self
                .admitted
                .iter()
                .min_by_key(|(_, admission)| admission.order)
                .map(|(oldest, _)| oldest.clone());
            if let Some(oldest) = oldest {
                self.admitted.remove(&oldest);
            }
        }
        let order = self.next_order;
        self.next_order = order.saturating_add(1);
        self.admitted.insert(
            key,
            RemoteSubscriberAdmission {
                claims: Arc::clone(claims),
                order,
            },
        );
    }

    /// Forget the admissions on `topic` that `revoked` ends, and count them.
    fn forget(&mut self, topic: &TopicName, revoked: &RevocationFloors<PrincipalAid>) -> usize {
        let before = self.admitted.len();
        self.admitted.retain(|key, admission| {
            &key.topic != topic
                || check_admission_floors(&admission.claims, revoked, PrincipalAid::clone).is_ok()
        });
        before.saturating_sub(self.admitted.len())
    }
}

fn check_admission_floors<Key: Ord + Clone>(
    claims: &EvidenceClaims,
    floors: &RevocationFloors<Key>,
    key_of: impl Fn(&PrincipalAid) -> Key,
) -> Result<(), AuthorizationRefusal> {
    let ProofEvidence::Request { binding, .. } = &claims.proof else {
        return Err(AuthorizationRefusal::Purpose);
    };
    check_request_floors(floors, binding, claims, key_of)
}

/// Check the principals that one local topic handle draws authority from.
fn check_handle_floors<Key: Ord + Clone>(
    authority: &TopicAuthorityRequest,
    floors: &RevocationFloors<Key>,
    key_of: impl Fn(&PrincipalAid) -> Key,
) -> Result<(), AuthorizationRefusal> {
    floors.check(
        &key_of(&authority.grant_issuer),
        AuthorityRevision::new(authority.authority_revision),
    )?;
    for principal in [&authority.principal, &authority.actor.controller] {
        if principal != &authority.grant_issuer && floors.is_evicted(&key_of(principal)) {
            return Err(AuthorizationRefusal::Stale);
        }
    }
    Ok(())
}

/// The floors of one eviction alone, which decide what that eviction ends.
fn only_floor(revoked: &PrincipalAid, floor: AuthorityRevision) -> RevocationFloors<PrincipalAid> {
    let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
    let _recorded = floors.raise(revoked.clone(), floor);
    floors
}

/// Watchdog tasks that an eviction has stopped but not joined yet. If the eviction is
/// cancelled, they return to `retiring`, so [`Mesh::close_topics`] still joins them.
struct RetireOnDrop<'a, Id: MeshIdentity> {
    mesh: &'a Mesh<Id>,
    tasks: Vec<JoinHandle<Result<(), MeshCloseError>>>,
}

impl<Id: MeshIdentity> RetireOnDrop<'_, Id> {
    /// Join every task and count those whose teardown failed.
    async fn join_all(mut self) -> usize {
        let mut failed: usize = 0;
        while let Some(task) = self.tasks.last_mut() {
            let joined = task.await;
            // Disarm only after the join completes, so a cancelled await keeps the task.
            self.tasks.pop();
            if !matches!(joined, Ok(Ok(()))) {
                failed = failed.saturating_add(1);
            }
        }
        failed
    }
}

impl<Id: MeshIdentity> Drop for RetireOnDrop<'_, Id> {
    fn drop(&mut self) {
        if self.tasks.is_empty() {
            return;
        }
        let mut registry = self
            .mesh
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let TopicLifecycleRegistry::Open { retiring, .. } = &mut *registry {
            reap_finished(retiring);
            retiring.append(&mut self.tasks);
        }
    }
}

impl<Id: MeshIdentity> Mesh<Id> {
    /// Immediately revoke and undeclare active topic handles owned by `revoked`
    /// whose `authority_revision < min_authority_revision` (`B11`).
    pub(crate) fn evict_topic_tasks_for_principal(
        &self,
        revoked: &PrincipalAid,
        min_authority_revision: AuthorityRevision,
    ) -> usize {
        let eviction = only_floor(revoked, min_authority_revision);
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            active, retiring, ..
        } = &mut *registry
        else {
            return 0;
        };
        reap_finished(retiring);
        let before = active.len();
        for (_, entry) in active.extract_if(.., |_, entry| {
            check_handle_floors(&entry.owner.authority, &eviction, PrincipalAid::clone).is_err()
        }) {
            entry.owner.target.revoke();
            let _already_stopped: Result<(), ()> = entry.stop.send(());
            retiring.push(entry.task);
        }
        before.saturating_sub(active.len())
    }

    /// Raise the floor of `subscriber` on `topic`, then revoke the local
    /// subscribers it ends and wait until they are undeclared (`B18`).
    pub(crate) async fn evict_topic_subscriber(
        &self,
        topic: &TopicName,
        subscriber: &PrincipalAid,
        min_authority_revision: AuthorityRevision,
    ) -> TopicSubscriberEvictionReport {
        let mut report = TopicSubscriberEvictionReport {
            evicted_local_subscribers: 0,
            failed_local_teardowns: 0,
            known_remote_sessions: 0,
            floor_state: RevocationFloorState::Exact,
        };
        let stopped = {
            let mut registry = self
                .topics_ref()
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let TopicLifecycleRegistry::Open {
                active,
                retiring,
                subscriber_floors,
                remote_subscribers,
                ..
            } = &mut *registry
            else {
                return report;
            };
            reap_finished(retiring);
            let floor = subscriber_floors.raise(topic, subscriber, min_authority_revision);
            report.floor_state = subscriber_floors.state(topic);
            let eviction = only_floor(subscriber, floor);
            report.known_remote_sessions = remote_subscribers.forget(topic, &eviction);
            let tasks = active
                .extract_if(.., |_, entry| {
                    matches!(entry.owner.target, TopicRevocationTarget::Subscriber(_))
                        && &entry.owner.authority.topic == topic
                        && check_handle_floors(
                            &entry.owner.authority,
                            &eviction,
                            PrincipalAid::clone,
                        )
                        .is_err()
                })
                .map(|(_, entry)| {
                    entry.owner.target.revoke();
                    // Every task stops before the first is awaited, so one slow teardown
                    // delays none of the others.
                    let _already_stopped: Result<(), ()> = entry.stop.send(());
                    entry.task
                })
                .collect();
            RetireOnDrop { mesh: self, tasks }
        };
        report.evicted_local_subscribers = stopped.tasks.len();
        report.failed_local_teardowns = stopped.join_all().await;
        report
    }

    /// Whether the subscriber floors that apply to `topic` still tell subscribers apart.
    pub(crate) fn topic_subscriber_floor_state(&self, topic: &TopicName) -> RevocationFloorState {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*registry {
            TopicLifecycleRegistry::Open {
                subscriber_floors, ..
            } => subscriber_floors.state(topic),
            TopicLifecycleRegistry::Closed => RevocationFloorState::Exact,
        }
    }

    /// Check a local subscriber before anything is declared on the transport.
    pub(super) fn check_topic_subscriber_floor(
        &self,
        authority: &TopicAuthorityRequest,
    ) -> Result<(), TopicRegistrationError> {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*registry {
            TopicLifecycleRegistry::Open {
                subscriber_floors, ..
            } => subscriber_floors.check_local(authority),
            TopicLifecycleRegistry::Closed => Err(TopicRegistrationError::MeshClosed),
        }
    }

    /// Check a verified remote subscriber against the floors of `topic`.
    pub(crate) fn check_remote_topic_subscriber(
        &self,
        topic: &TopicName,
        claims: &EvidenceClaims,
    ) -> Result<(), AuthorizationDenial> {
        let registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match &*registry {
            TopicLifecycleRegistry::Open {
                subscriber_floors, ..
            } => subscriber_floors.check_remote(topic, claims),
            TopicLifecycleRegistry::Closed => Err(AuthorizationDenial::Forbidden),
        }
    }

    /// Remember the session of a request that passed every admission step. Its floors
    /// are checked again under the same lock, so an eviction that ran in between
    /// either refuses the session here or counts it.
    pub(crate) fn remember_remote_topic_subscriber(
        &self,
        topic: &TopicName,
        claims: &Arc<EvidenceClaims>,
    ) -> Result<(), AuthorizationDenial> {
        let ProofEvidence::Request { binding, .. } = &claims.proof else {
            return Err(AuthorizationDenial::Forbidden);
        };
        let mut registry = self
            .topics_ref()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let TopicLifecycleRegistry::Open {
            subscriber_floors,
            remote_subscribers,
            ..
        } = &mut *registry
        else {
            return Err(AuthorizationDenial::Forbidden);
        };
        subscriber_floors.check_remote(topic, claims)?;
        remote_subscribers.remember(topic, &binding.caller, claims);
        Ok(())
    }
}

#[cfg(all(test, not(bombay_layer_check)))]
#[path = "../../../tests/remote_topic_eviction_whitebox/mod.rs"]
mod whitebox;

#[cfg(test)]
mod tests {
    use super::super::tests::subscribe_binding;
    use super::*;
    use crate::ports::identity::{AuthorityTime, ScopedActorId, VerificationEpoch};
    use crate::ports::topic::{TopicContract, TopicOperation};

    fn admission(runtime: &str) -> (CallerSession, Arc<EvidenceClaims>) {
        let binding = subscribe_binding(runtime);
        let session = binding.caller.clone();
        let claims = EvidenceClaims {
            epoch: VerificationEpoch(0),
            expires_at: AuthorityTime(u64::MAX),
            proof: ProofEvidence::Reply(binding),
        };
        (session, Arc::new(claims))
    }

    fn topic(name: &str) -> TopicName {
        TopicName::try_from(name).expect("valid topic")
    }

    fn subscriber(index: usize) -> PrincipalAid {
        format!("DA{index:A>42}")
            .parse()
            .expect("valid subscriber AID")
    }

    /// Whether `subscriber` may subscribe to `topic` on revision 0 of its own authority.
    fn admits(
        floors: &TopicSubscriberFloors,
        topic: &TopicName,
        subscriber: &PrincipalAid,
    ) -> bool {
        let binding = subscribe_binding("rt");
        floors
            .check_local(&TopicAuthorityRequest {
                deployment: binding.deployment,
                tenant: binding.scope.tenant,
                topic: topic.clone(),
                contract: TopicContract::Ephemeral,
                operation: TopicOperation::Subscribe,
                actor: ScopedActorId {
                    controller: subscriber.clone(),
                    name: binding.scope.actor.name,
                },
                principal: subscriber.clone(),
                grant_issuer: subscriber.clone(),
                authority_revision: 0,
            })
            .is_ok()
    }

    #[test]
    fn churn_on_one_topic_never_refuses_a_subscriber_of_another() {
        let floor = AuthorityRevision::new(1);
        let [busy, quiet, untouched] = ["busy", "quiet", "untouched"].map(topic);
        let mut floors = TopicSubscriberFloors::new();
        assert_eq!(floors.raise(&quiet, &subscriber(0), floor), floor);
        for index in 0..FLOORS_PER_TOPIC.get() {
            assert_eq!(floors.raise(&busy, &subscriber(index), floor), floor);
        }
        assert_eq!(floors.state(&busy), RevocationFloorState::Exact);
        let bystander = subscriber(FLOORS_PER_TOPIC.get() + 1);
        assert!(admits(&floors, &busy, &bystander));

        assert_eq!(
            floors.raise(&busy, &subscriber(FLOORS_PER_TOPIC.get()), floor),
            floor
        );
        assert_eq!(
            floors.state(&busy),
            RevocationFloorState::Saturated {
                overflow_floor: floor
            }
        );
        assert!(!admits(&floors, &busy, &bystander));
        for other in [&quiet, &untouched] {
            assert_eq!(floors.state(other), RevocationFloorState::Exact);
            assert!(admits(&floors, other, &bystander));
        }
        assert!(!admits(&floors, &quiet, &subscriber(0)));
    }

    #[test]
    fn topics_beyond_the_cap_share_floors_without_touching_the_others() {
        let floor = AuthorityRevision::new(1);
        let mut floors = TopicSubscriberFloors::new();
        // A zero floor revokes nothing, so it takes no topic's place.
        assert_eq!(
            floors.raise(&topic("zero"), &subscriber(0), AuthorityRevision::ZERO),
            AuthorityRevision::ZERO
        );
        for index in 0..TOPICS_WITH_OWN_FLOORS {
            let _recorded = floors.raise(&topic(&format!("own/{index}")), &subscriber(0), floor);
        }
        assert_eq!(floors.own.len(), TOPICS_WITH_OWN_FLOORS);

        let [late, later] = ["late", "later"].map(topic);
        assert_eq!(floors.raise(&late, &subscriber(0), floor), floor);
        assert_eq!(floors.own.len(), TOPICS_WITH_OWN_FLOORS);
        assert!(!admits(&floors, &late, &subscriber(0)));
        // Sharing keeps topics exact until the shared floors saturate.
        assert!(admits(&floors, &later, &subscriber(0)));
        for index in 1..=FLOORS_PER_TOPIC.get() {
            let _recorded = floors.raise(&late, &subscriber(index), floor);
        }
        let saturated = RevocationFloorState::Saturated {
            overflow_floor: floor,
        };
        assert_eq!(floors.state(&later), saturated);
        assert!(!admits(&floors, &later, &subscriber(0)));
        let last_own = topic(&format!("own/{}", TOPICS_WITH_OWN_FLOORS - 1));
        assert_eq!(floors.state(&last_own), RevocationFloorState::Exact);
        assert!(admits(&floors, &last_own, &subscriber(1)));
    }

    #[test]
    fn a_full_index_forgets_only_the_oldest_remote_admission() {
        let topic = TopicName::try_from("events/orders").expect("valid topic");
        let mut remote = RemoteTopicSubscribers::default();
        let mut sessions = Vec::new();
        for index in 0..=ADMITTED_REMOTE_SUBSCRIBERS {
            let (session, claims) = admission(&format!("rt-{index}"));
            if index == ADMITTED_REMOTE_SUBSCRIBERS {
                // Readmission refreshes the first session, so the second is now the oldest.
                let (first, first_claims) = admission("rt-0");
                remote.remember(&topic, &first, &first_claims);
                assert_eq!(remote.admitted.len(), ADMITTED_REMOTE_SUBSCRIBERS);
            }
            remote.remember(&topic, &session, &claims);
            sessions.push(session);
        }
        assert_eq!(remote.admitted.len(), ADMITTED_REMOTE_SUBSCRIBERS);
        let forgotten: Vec<&CallerSession> = sessions
            .iter()
            .filter(|session| {
                !remote.admitted.contains_key(&RemoteSubscriberKey {
                    topic: topic.clone(),
                    session: (*session).clone(),
                })
            })
            .collect();
        assert_eq!(forgotten, [&sessions[1]]);
    }
}
