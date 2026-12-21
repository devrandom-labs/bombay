//! Mutable simulated topic authority controller for tests (`TOPIC-02`, `TOPIC-04`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::ports::identity::{
    AuthorityTime, AuthorizationDenial, AuthorizationRefusal, CallerSession, DiscoveryEpoch,
    NodeAid, PrincipalAid,
};
use crate::ports::topic::{
    TopicAuthorityRequest, TopicName, TopicOperation, TopicPublicationBinding,
};

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct LocalTopicGrantKey {
    topic: TopicName,
    operation: TopicOperationKey,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
enum TopicOperationKey {
    Publish,
    Subscribe,
}

impl From<TopicOperation> for TopicOperationKey {
    fn from(operation: TopicOperation) -> Self {
        match operation {
            TopicOperation::Publish => Self::Publish,
            TopicOperation::Subscribe => Self::Subscribe,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct RemotePublisherKey {
    topic: TopicName,
    publisher: NodeAid,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct SubscriberAclKey {
    topic: TopicName,
    subscriber: PrincipalAid,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct DelegatedPublisherBinding {
    node: NodeAid,
    principal: PrincipalAid,
    controller: PrincipalAid,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TopicGrantMetadata {
    issuer: PrincipalAid,
    revision: u64,
}

#[derive(Debug, Default)]
struct TopicAuthorityState {
    revoked_local: BTreeMap<LocalTopicGrantKey, AuthorizationRefusal>,
    denied_remote: BTreeSet<RemotePublisherKey>,
    denied_subscribers: BTreeSet<SubscriberAclKey>,
    authority_time: Option<AuthorityTime>,
    default_expires_at: Option<AuthorityTime>,
    topic_expires_at: BTreeMap<TopicName, AuthorityTime>,
    topic_grants: BTreeMap<TopicName, TopicGrantMetadata>,
    discovery_epoch: Option<DiscoveryEpoch>,
    delegated_publishers: BTreeSet<DelegatedPublisherBinding>,
}

/// Cloneable dynamic topic authority controller attached to
/// [`SimulatedMeshIdentity`](super::SimulatedMeshIdentity).
///
/// Allows tests to grant/revoke local `Publish` and `Subscribe` permissions
/// live, deny specific remote publishers, advance `authority_time` or
/// `discovery_epoch`, configure `expires_at` bounds, and authorize delegated
/// `(node -> principal, controller)` publisher bindings.
#[derive(Clone, Debug, Default)]
pub struct SimulatedTopicAuthority {
    state: Arc<Mutex<TopicAuthorityState>>,
}

impl SimulatedTopicAuthority {
    /// Construct an initially permissive simulated topic authority.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Revoke local `operation` (`Publish` or `Subscribe`) on `topic`.
    pub fn revoke_local(
        &self,
        topic: TopicName,
        operation: TopicOperation,
        refusal: AuthorizationRefusal,
    ) {
        let mut state = self.state.lock();
        state.revoked_local.insert(
            LocalTopicGrantKey {
                topic,
                operation: operation.into(),
            },
            refusal,
        );
    }

    /// Re-grant local `operation` on `topic`.
    pub fn grant_local(&self, topic: &TopicName, operation: TopicOperation) {
        let mut state = self.state.lock();
        state.revoked_local.remove(&LocalTopicGrantKey {
            topic: topic.clone(),
            operation: operation.into(),
        });
    }

    /// Deny inbound verified publications from `publisher` on `topic`.
    pub fn deny_remote_publisher(
        &self,
        topic: TopicName,
        publisher: NodeAid,
        denial: AuthorizationDenial,
    ) {
        let AuthorizationDenial::Forbidden = denial;
        let mut state = self.state.lock();
        state
            .denied_remote
            .insert(RemotePublisherKey { topic, publisher });
    }

    /// Remove a remote-publisher denial on `topic`.
    pub fn allow_remote_publisher(&self, topic: &TopicName, publisher: &NodeAid) {
        let mut state = self.state.lock();
        state.denied_remote.remove(&RemotePublisherKey {
            topic: topic.clone(),
            publisher: publisher.clone(),
        });
    }

    /// Deny subscriber `principal` from subscribing to or replaying `topic` (`B6`).
    pub fn deny_subscriber(
        &self,
        topic: TopicName,
        subscriber: PrincipalAid,
        denial: AuthorizationDenial,
    ) {
        let AuthorizationDenial::Forbidden = denial;
        let mut state = self.state.lock();
        state
            .denied_subscribers
            .insert(SubscriberAclKey { topic, subscriber });
    }

    /// Re-allow subscriber `principal` on `topic` (`B6`).
    pub fn allow_subscriber(&self, topic: &TopicName, subscriber: &PrincipalAid) {
        let mut state = self.state.lock();
        state.denied_subscribers.remove(&SubscriberAclKey {
            topic: topic.clone(),
            subscriber: subscriber.clone(),
        });
    }

    /// Override the live authority clock reading consulted during verification.
    pub fn set_authority_time(&self, time: AuthorityTime) {
        let mut state = self.state.lock();
        state.authority_time = Some(time);
    }

    /// Read the overridden authority clock, if configured.
    #[must_use]
    pub fn authority_time(&self) -> Option<AuthorityTime> {
        let state = self.state.lock();
        state.authority_time
    }

    /// Override the default expiry bound embedded in topic publications.
    pub fn set_default_publication_expires_at(&self, expires_at: AuthorityTime) {
        let mut state = self.state.lock();
        state.default_expires_at = Some(expires_at);
    }

    /// Override the expiry bound embedded in topic publications for `topic`.
    pub fn set_publication_expires_at(&self, topic: TopicName, expires_at: AuthorityTime) {
        let mut state = self.state.lock();
        state.topic_expires_at.insert(topic, expires_at);
    }

    /// Override the grant issuer and authority revision embedded for `topic`.
    pub fn set_grant_issuer(&self, topic: TopicName, issuer: PrincipalAid, revision: u64) {
        let mut state = self.state.lock();
        state
            .topic_grants
            .insert(topic, TopicGrantMetadata { issuer, revision });
    }

    /// Override the live [`DiscoveryEpoch`] reported by the node.
    pub fn set_discovery_epoch(&self, epoch: DiscoveryEpoch) {
        let mut state = self.state.lock();
        state.discovery_epoch = Some(epoch);
    }

    /// Explicitly authorize a delegated `(node, principal, controller)` binding
    /// during topic publication verification.
    pub fn allow_delegated_publisher(
        &self,
        node: NodeAid,
        principal: PrincipalAid,
        controller: PrincipalAid,
    ) {
        let mut state = self.state.lock();
        state
            .delegated_publishers
            .insert(DelegatedPublisherBinding {
                node,
                principal,
                controller,
            });
    }

    pub(super) fn discovery_epoch(&self) -> Option<DiscoveryEpoch> {
        let state = self.state.lock();
        state.discovery_epoch
    }

    pub(super) fn grant_issuer(&self, topic: &TopicName) -> Option<PrincipalAid> {
        let state = self.state.lock();
        state
            .topic_grants
            .get(topic)
            .map(|meta| meta.issuer.clone())
    }

    pub(super) fn authority_revision(&self, topic: &TopicName) -> Option<u64> {
        let state = self.state.lock();
        state.topic_grants.get(topic).map(|meta| meta.revision)
    }

    pub(super) fn publication_expires_at(&self, topic: &TopicName) -> Option<AuthorityTime> {
        let state = self.state.lock();
        state
            .topic_expires_at
            .get(topic)
            .copied()
            .or(state.default_expires_at)
    }

    pub(super) fn authorize_local(
        &self,
        request: &TopicAuthorityRequest,
    ) -> Result<(), AuthorizationRefusal> {
        let state = self.state.lock();
        let key = LocalTopicGrantKey {
            topic: request.topic.clone(),
            operation: request.operation.into(),
        };
        if let Some(refusal) = state.revoked_local.get(&key) {
            return Err(*refusal);
        }
        Ok(())
    }

    pub(super) fn authorize_remote(
        &self,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        let state = self.state.lock();
        let key = RemotePublisherKey {
            topic: binding.topic.clone(),
            publisher: binding.publisher.node.clone(),
        };
        if state.denied_remote.contains(&key) {
            return Err(AuthorizationDenial::Forbidden);
        }
        Ok(())
    }

    pub(super) fn authorize_subscriber(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        let state = self.state.lock();
        let key = SubscriberAclKey {
            topic: topic.clone(),
            subscriber: subscriber.principal.clone(),
        };
        if state.denied_subscribers.contains(&key) {
            return Err(AuthorizationDenial::Forbidden);
        }
        Ok(())
    }

    pub(super) fn is_delegated_publisher(
        &self,
        node: &NodeAid,
        principal: &PrincipalAid,
        controller: &PrincipalAid,
    ) -> bool {
        let state = self.state.lock();
        state
            .delegated_publishers
            .contains(&DelegatedPublisherBinding {
                node: node.clone(),
                principal: principal.clone(),
                controller: controller.clone(),
            })
    }
}
