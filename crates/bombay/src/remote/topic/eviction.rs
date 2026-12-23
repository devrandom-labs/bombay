//! Revocation of topic authority: node-wide (`B11`) and per topic (`B18`).

use core::num::NonZeroUsize;
use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use super::super::mesh::{Mesh, MeshIdentity, TopicSubscriberEvictionReport, check_request_floors};
use super::{
    TopicLifecycleEntry, TopicLifecycleRegistry, TopicRegistrationError, TopicRevocationTarget,
    join_topic_entry, reap_finished,
};
use crate::domain::auth::{EvidenceClaims, RevocationFloors};
use crate::ports::identity::{
    AuthorityRevision, AuthorizationDenial, AuthorizationRefusal, CallerSession, PrincipalAid,
    ProofEvidence, RevocationFloorState,
};
use crate::ports::topic::{TopicAuthorityRequest, TopicName};

/// Per-topic subscriber floors one node keeps before they saturate.
pub(super) const TOPIC_SUBSCRIBER_FLOORS: NonZeroUsize = NonZeroUsize::new(4_096).unwrap();
/// Most recent remote subscriber admissions one node remembers.
const ADMITTED_REMOTE_SUBSCRIBERS: usize = 4_096;

/// One subscriber's authority on one topic.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) struct TopicSubscriberKey {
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

pub(super) fn check_local_subscriber(
    floors: &RevocationFloors<TopicSubscriberKey>,
    authority: &TopicAuthorityRequest,
) -> Result<(), TopicRegistrationError> {
    check_handle_floors(authority, floors, |principal| {
        TopicSubscriberKey::new(&authority.topic, principal)
    })
    .map_err(TopicRegistrationError::Revoked)
}

/// The floors of one eviction alone, which decide what that eviction ends.
fn only_floor(revoked: &PrincipalAid, floor: AuthorityRevision) -> RevocationFloors<PrincipalAid> {
    let mut floors = RevocationFloors::new(NonZeroUsize::MIN);
    let _recorded = floors.raise(revoked.clone(), floor);
    floors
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
        let evicted: Vec<TopicLifecycleEntry> = {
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
            let floor = subscriber_floors.raise(
                TopicSubscriberKey::new(topic, subscriber),
                min_authority_revision,
            );
            report.floor_state = subscriber_floors.state();
            let eviction = only_floor(subscriber, floor);
            report.known_remote_sessions = remote_subscribers.forget(topic, &eviction);
            active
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
                .map(|(_, entry)| entry)
                .inspect(|entry| entry.owner.target.revoke())
                .collect()
        };
        report.evicted_local_subscribers = evicted.len();
        for entry in evicted {
            if join_topic_entry(entry).await.is_err() {
                report.failed_local_teardowns = report.failed_local_teardowns.saturating_add(1);
            }
        }
        report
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
            } => check_local_subscriber(subscriber_floors, authority),
            TopicLifecycleRegistry::Closed => Err(TopicRegistrationError::MeshClosed),
        }
    }

    /// Check a verified remote subscriber against the floors of `topic` and
    /// remember its session in one step, so an eviction either refuses the
    /// admission or counts it.
    pub(crate) fn admit_remote_topic_subscriber(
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
        check_admission_floors(claims, subscriber_floors, |principal| {
            TopicSubscriberKey::new(topic, principal)
        })
        .map_err(|_stale| AuthorizationDenial::Forbidden)?;
        remote_subscribers.remember(topic, &binding.caller, claims);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::subscribe_binding;
    use super::*;
    use crate::ports::identity::{AuthorityTime, VerificationEpoch};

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
