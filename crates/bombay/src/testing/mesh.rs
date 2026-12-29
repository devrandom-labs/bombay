//! A simulated mesh identity for tests and examples; production refuses it.

use core::fmt::Write as _;
use core::future::{Future, ready};
use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::topic::SimulatedTopicAuthority;
use crate::domain::wire::topic;
use crate::ports::identity::{
    ActorName, AdvertisementLimits, AdvertisementRoute, AdvertisementWithdrawal, AuthorityTime,
    AuthorizationDenial, AuthorizationRefusal, CallerSession, DelegationChain, DelegationGrant,
    DelegationLimits, DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingSupport, GrantId,
    GrantParent, GrantRefusal, HostingGrant, IdentifierError, IdentityAssurance, InvalidEvidence,
    IssuerAuthority, NodeAdvertisement, NodeAid, PrincipalAid, ProofEvidence, ProofPurpose,
    ProofSubject, ProtectionInput, RequestBinding, RouteCacheConfig, TenantId, VerificationContext,
    VerificationEpoch, VerificationFailure, VerificationInput,
};
use crate::ports::topic::{
    TopicAuthorityRequest, TopicContract, TopicName, TopicPublicationBinding,
};
use crate::remote::{
    DEFAULT_MESH_WIRE_LIMITS, EnvelopeError, ExpectedEpoch, MeshIdentity, MeshWireLimits, Network,
    OwnedResponderAuthority, OwnershipEpoch, QueryLimits, ResponderGrantRefusal, discovery,
    request_binding,
};

/// The grant every simulated request delegation names.
const SIMULATED_GRANT: &str = "EHJvb3QtZ3JhbnQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
/// The issuer of a node's delegation to itself, which cannot issue its own grant.
const SIMULATED_ROOT: &str = "EHJvb3QtYXV0aG9yaXR5AAAAAAAAAAAAAAAAAAAAAAAA";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum AdvertisementPolicy {
    #[default]
    Permit,
    Deny,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct RedirectEdge {
    from: NodeAid,
    to: NodeAid,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct ResponderGrantKey {
    node: NodeAid,
    actor: ActorName,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActorHostingState {
    Epoch(OwnershipEpoch),
    Revoked,
}

/// Simulated responder hosting grant and optional authoritative ownership epoch (`QUERY-06`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SimulatedResponderGrant {
    /// Local hosting grant authorizing the target actor host.
    pub hosting: HostingGrant,
    /// Current controller authority state (active revision or revoked).
    pub controller: IssuerAuthority,
    /// Authoritative ownership epoch known to local placement/identity authority, if fenced.
    pub authoritative_epoch: Option<OwnershipEpoch>,
}

/// A mesh identity whose proofs are keyed SHA-256 digests of one shared secret.
///
/// Its assurance is [`IdentityAssurance::SimulatedTestOnly`]: any holder of
/// the secret can forge any node's proof, so an application started with
/// [`App::identity`](crate::App::identity) refuses it; tests and examples
/// start it with [`App::test_identity`](crate::App::test_identity). Nodes with
/// different secrets reject each other's requests, replies and denials; nodes
/// with the same secret verify each other whatever toolchain built them.
#[derive(Debug)]
pub struct SimulatedMeshIdentity {
    node: NodeAid,
    deployment: DeploymentId,
    tenant: TenantId,
    network: Network,
    secret: u64,
    denied: BTreeSet<Box<str>>,
    discovery_epoch: DiscoveryEpoch,
    authority_time: AuthorityTime,
    advertisement_expires_at: AuthorityTime,
    advertisement_policy: AdvertisementPolicy,
    allowed_redirects: BTreeSet<RedirectEdge>,
    route_cache_config: RouteCacheConfig,
    query_limits: QueryLimits,
    wire_limits: MeshWireLimits,
    hosting_epoch: Option<OwnershipEpoch>,
    actor_hosting: BTreeMap<Box<str>, ActorHostingState>,
    responder_grants: BTreeMap<ResponderGrantKey, SimulatedResponderGrant>,
    topic_authority: Option<SimulatedTopicAuthority>,
    grant_issuer: Option<PrincipalAid>,
    authority_revision: Arc<AtomicU64>,
}

/// Why a simulated proof was not issued or did not verify.
#[derive(Debug, thiserror::Error)]
pub enum SimulatedProofError {
    /// The protected bytes are not a call envelope.
    #[error("the protected bytes are not a call envelope")]
    Envelope(#[source] EnvelopeError),
    /// The proof was not made with this secret for these bytes and signer.
    #[error("the proof does not match the protected bytes and signer")]
    Mismatch,
    /// The simulated grant identifier did not parse.
    #[error("the simulated grant identifier did not parse")]
    Grant(#[source] IdentifierError),
    /// The simulated delegation was refused.
    #[error("the simulated delegation was refused: {0:?}")]
    Delegation(GrantRefusal),
    /// The simulated root issuer did not parse.
    #[error("the simulated root issuer did not parse")]
    Root(#[source] IdentifierError),
    /// A forwarding proof requires forwarding provenance in the request binding.
    #[error("a forwarding proof requires forwarding provenance")]
    MissingForwarding,
    /// The protected bytes are not a valid discovery advertisement or withdrawal.
    #[error("the protected bytes are not a valid discovery message")]
    Discovery(#[source] discovery::DiscoveryCodecError),
    /// The protected bytes are not a valid topic publication envelope.
    #[error("the protected bytes are not a valid topic publication")]
    Topic(#[source] topic::TopicCodecError),
}

impl SimulatedMeshIdentity {
    /// A node of `deployment`, proving with `secret`.
    #[must_use]
    pub fn new(node: NodeAid, deployment: DeploymentId, network: Network, secret: u64) -> Self {
        Self {
            node,
            deployment,
            tenant: TenantId::default(),
            network,
            secret,
            denied: BTreeSet::new(),
            discovery_epoch: DiscoveryEpoch::Volatile,
            authority_time: AuthorityTime(0),
            advertisement_expires_at: AuthorityTime(u64::MAX),
            advertisement_policy: AdvertisementPolicy::Permit,
            allowed_redirects: BTreeSet::new(),
            route_cache_config: RouteCacheConfig::standard(),
            query_limits: QueryLimits::standard(),
            wire_limits: DEFAULT_MESH_WIRE_LIMITS,
            hosting_epoch: None,
            actor_hosting: BTreeMap::new(),
            responder_grants: BTreeMap::new(),
            topic_authority: None,
            grant_issuer: None,
            authority_revision: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Override the outbound `grant_issuer` attached to requests from this simulated node (`B11`).
    #[must_use]
    pub fn with_grant_issuer(mut self, grant_issuer: PrincipalAid) -> Self {
        self.grant_issuer = Some(grant_issuer);
        self
    }

    /// Share an [`AtomicU64`] controlling outbound request `authority_revision` (`B11`).
    #[must_use]
    pub fn with_authority_revision(mut self, revision: Arc<AtomicU64>) -> Self {
        self.authority_revision = revision;
        self
    }

    /// Deny every verified inbound call of `method` with an authenticated denial.
    #[must_use]
    pub fn deny(mut self, method: &str) -> Self {
        self.denied.insert(method.into());
        self
    }

    /// Configure the monotonic discovery epoch published by this simulated node.
    #[must_use]
    pub const fn with_discovery_epoch(mut self, epoch: DiscoveryEpoch) -> Self {
        self.discovery_epoch = epoch;
        self
    }

    /// Configure the authority clock reading used when verifying discovery expiry.
    #[must_use]
    pub const fn with_authority_time(mut self, authority_time: AuthorityTime) -> Self {
        self.authority_time = authority_time;
        self
    }

    /// Configure the expiry bound embedded in this node's advertisements and withdrawals.
    #[must_use]
    pub const fn with_advertisement_expires_at(mut self, expires_at: AuthorityTime) -> Self {
        self.advertisement_expires_at = expires_at;
        self
    }

    /// Refuse local advertisement authorization during startup (`DISC-02`).
    #[must_use]
    pub const fn deny_advertisement(mut self) -> Self {
        self.advertisement_policy = AdvertisementPolicy::Deny;
        self
    }

    /// Authorize cross-AID redirect traversal along the directed edge `(from, to)`.
    #[must_use]
    pub fn allow_redirect(mut self, from: NodeAid, to: NodeAid) -> Self {
        self.allowed_redirects.insert(RedirectEdge { from, to });
        self
    }

    /// Override the bounded [`RouteCacheConfig`] used by this node's mesh.
    #[must_use]
    pub const fn with_route_cache_config(mut self, config: RouteCacheConfig) -> Self {
        self.route_cache_config = config;
        self
    }

    /// Override the caller [`QueryLimits`] enforced by this node's mesh (`QUERY-04`).
    #[must_use]
    pub const fn with_query_limits(mut self, limits: QueryLimits) -> Self {
        self.query_limits = limits;
        self
    }

    /// Override the [`MeshWireLimits`] enforced by this node's mesh (`B12`).
    #[must_use]
    pub const fn with_wire_limits(mut self, limits: MeshWireLimits) -> Self {
        self.wire_limits = limits;
        self
    }

    /// Configure the node-level fallback hosting epoch for inbound calls (`QUERY-06`).
    #[must_use]
    pub const fn with_hosting_epoch(mut self, epoch: OwnershipEpoch) -> Self {
        self.hosting_epoch = Some(epoch);
        self
    }

    /// Configure an actor-scoped hosting epoch for `actor` (`QUERY-06`).
    #[must_use]
    pub fn with_actor_hosting_epoch(mut self, actor: &'static str, epoch: OwnershipEpoch) -> Self {
        self.actor_hosting
            .insert(Box::from(actor), ActorHostingState::Epoch(epoch));
        self
    }

    /// Revoke local hosting authority for `actor` (`QUERY-06`).
    #[must_use]
    pub fn revoke_actor_hosting(mut self, actor: &'static str) -> Self {
        self.actor_hosting
            .insert(Box::from(actor), ActorHostingState::Revoked);
        self
    }

    /// Register a caller-side [`SimulatedResponderGrant`] for verifying replies from `(node, actor)` (`QUERY-06`).
    #[must_use]
    pub fn with_responder_grant(mut self, grant: SimulatedResponderGrant) -> Self {
        let key = ResponderGrantKey {
            node: grant.hosting.target.placement.node.clone(),
            actor: grant.hosting.target.actor.name.clone(),
        };
        self.responder_grants.insert(key, grant);
        self
    }

    /// Attach a mutable [`SimulatedTopicAuthority`] controlling live topic
    /// permissions, remote publisher denials, clock/expiry, and delegations.
    #[must_use]
    pub fn with_topic_authority(mut self, authority: SimulatedTopicAuthority) -> Self {
        self.topic_authority = Some(authority);
        self
    }

    fn proof_subject(
        &self,
        subject: ProofSubject<'_>,
        protected: &[u8],
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        match subject {
            ProofSubject::Request(binding) => {
                self.request_proof(ProofPurpose::Request, binding, protected)
            }
            ProofSubject::Forward(binding) => {
                self.request_proof(ProofPurpose::Forward, binding, protected)
            }
            ProofSubject::Reply(binding) => {
                self.request_proof(ProofPurpose::Reply, binding, protected)
            }
            ProofSubject::Denial(binding) => {
                self.request_proof(ProofPurpose::Denial, binding, protected)
            }
            ProofSubject::NodeAdvertisement(advertisement) => {
                Ok(self.advertisement_proof(advertisement, &self.node, protected))
            }
            ProofSubject::AdvertisementWithdrawal(withdrawal) => {
                Ok(self.withdrawal_proof(withdrawal, &self.node, protected))
            }
            ProofSubject::TopicPublication(binding) => {
                Ok(self.topic_publication_proof(binding, &self.node, protected))
            }
        }
    }

    fn advertisement_proof(
        &self,
        advertisement: &NodeAdvertisement,
        signer: &NodeAid,
        protected: &[u8],
    ) -> Box<[u8]> {
        let mut hasher = Sha256::new();
        hasher.update(self.secret.to_be_bytes());
        hasher.update([ProofPurpose::NodeAdvertisement as u8]);
        update_slice(&mut hasher, signer.to_qb64().as_bytes());
        update_slice(&mut hasher, advertisement.deployment().as_str().as_bytes());
        update_slice(&mut hasher, advertisement.tenant().as_str().as_bytes());
        update_slice(&mut hasher, advertisement.node().to_qb64().as_bytes());
        update_slice(&mut hasher, advertisement.runtime().as_str().as_bytes());
        update_epoch(&mut hasher, advertisement.version().epoch);
        hasher.update(advertisement.version().sequence.to_be_bytes());
        hasher.update(advertisement.wire_version().get().to_be_bytes());
        match advertisement.route() {
            AdvertisementRoute::Direct(direct) => {
                hasher.update([0_u8]);
                let endpoints = direct.endpoints();
                hasher.update(
                    u64::try_from(endpoints.len())
                        .unwrap_or(u64::MAX)
                        .to_be_bytes(),
                );
                for endpoint in endpoints {
                    update_slice(&mut hasher, endpoint.as_str().as_bytes());
                }
                let protocols = direct.protocols();
                hasher.update(
                    u64::try_from(protocols.len())
                        .unwrap_or(u64::MAX)
                        .to_be_bytes(),
                );
                for entry in protocols {
                    update_slice(&mut hasher, entry.protocol.as_str().as_bytes());
                    hasher.update(entry.schema_version.get().to_be_bytes());
                }
                hasher.update([match direct.forwarding() {
                    ForwardingSupport::Disabled => 0_u8,
                    ForwardingSupport::Enabled => 1_u8,
                }]);
            }
            AdvertisementRoute::Redirect { target } => {
                hasher.update([1_u8]);
                update_slice(&mut hasher, target.to_qb64().as_bytes());
            }
        }
        hasher.update(advertisement.ttl_millis().get().to_be_bytes());
        hasher.update(advertisement.expires_at().0.to_be_bytes());
        update_slice(&mut hasher, protected);
        finalize_hex(hasher)
    }

    fn withdrawal_proof(
        &self,
        withdrawal: &AdvertisementWithdrawal,
        signer: &NodeAid,
        protected: &[u8],
    ) -> Box<[u8]> {
        let mut hasher = Sha256::new();
        hasher.update(self.secret.to_be_bytes());
        hasher.update([ProofPurpose::AdvertisementWithdrawal as u8]);
        update_slice(&mut hasher, signer.to_qb64().as_bytes());
        update_slice(&mut hasher, withdrawal.deployment.as_str().as_bytes());
        update_slice(&mut hasher, withdrawal.tenant.as_str().as_bytes());
        update_slice(&mut hasher, withdrawal.node.to_qb64().as_bytes());
        update_slice(&mut hasher, withdrawal.runtime.as_str().as_bytes());
        update_epoch(&mut hasher, withdrawal.version.epoch);
        hasher.update(withdrawal.version.sequence.to_be_bytes());
        hasher.update(withdrawal.expires_at.0.to_be_bytes());
        update_slice(&mut hasher, protected);
        finalize_hex(hasher)
    }

    fn topic_publication_proof(
        &self,
        binding: &TopicPublicationBinding,
        signer: &NodeAid,
        protected: &[u8],
    ) -> Box<[u8]> {
        let mut hasher = Sha256::new();
        hasher.update(self.secret.to_be_bytes());
        hasher.update([ProofPurpose::TopicPublication as u8]);
        update_slice(&mut hasher, signer.to_qb64().as_bytes());
        update_slice(&mut hasher, binding.deployment.as_str().as_bytes());
        update_slice(&mut hasher, binding.tenant.as_str().as_bytes());
        update_slice(&mut hasher, binding.topic.as_str().as_bytes());
        hasher.update([match binding.contract {
            TopicContract::Ephemeral => 0_u8,
            TopicContract::ReplayableHistory => 1_u8,
        }]);
        hasher.update(binding.schema_version.get().to_be_bytes());
        update_slice(&mut hasher, binding.publisher.node.to_qb64().as_bytes());
        update_slice(
            &mut hasher,
            binding.publisher.principal.to_qb64().as_bytes(),
        );
        update_slice(&mut hasher, binding.publisher.runtime.as_str().as_bytes());
        update_slice(
            &mut hasher,
            binding.publisher.actor.controller.to_qb64().as_bytes(),
        );
        update_slice(
            &mut hasher,
            binding.publisher.actor.name.as_str().as_bytes(),
        );
        update_epoch(&mut hasher, binding.epoch);
        hasher.update(binding.sequence.to_be_bytes());
        update_slice(&mut hasher, binding.grant_issuer.to_qb64().as_bytes());
        hasher.update(binding.authority_revision.to_be_bytes());
        hasher.update(binding.expires_at.0.to_be_bytes());
        update_slice(&mut hasher, protected);
        finalize_hex(hasher)
    }

    fn request_proof(
        &self,
        purpose: ProofPurpose,
        binding: &RequestBinding,
        protected: &[u8],
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        let signer = match purpose {
            ProofPurpose::Request => binding.caller.principal.to_qb64(),
            ProofPurpose::Forward => binding
                .forwarding
                .as_ref()
                .ok_or(SimulatedProofError::MissingForwarding)?
                .last_hop()
                .gateway
                .to_qb64(),
            ProofPurpose::Reply | ProofPurpose::Denial => binding.target.node.to_qb64(),
            ProofPurpose::NodeAdvertisement
            | ProofPurpose::AdvertisementWithdrawal
            | ProofPurpose::TopicPublication => {
                return Err(SimulatedProofError::Mismatch);
            }
        };
        let mut hasher = Sha256::new();
        hasher.update(self.secret.to_be_bytes());
        hasher.update([purpose as u8]);
        update_slice(&mut hasher, signer.as_bytes());
        update_slice(&mut hasher, binding.deployment.as_str().as_bytes());
        update_slice(&mut hasher, binding.caller.principal.to_qb64().as_bytes());
        update_slice(&mut hasher, binding.caller.runtime.as_str().as_bytes());
        update_slice(&mut hasher, binding.scope.tenant.as_str().as_bytes());
        update_slice(
            &mut hasher,
            binding.scope.actor.controller.to_qb64().as_bytes(),
        );
        update_slice(&mut hasher, binding.scope.actor.name.as_str().as_bytes());
        update_slice(&mut hasher, binding.scope.protocol.as_str().as_bytes());
        update_slice(
            &mut hasher,
            binding.scope.operation.name.as_str().as_bytes(),
        );
        update_slice(&mut hasher, binding.target.node.to_qb64().as_bytes());
        update_slice(&mut hasher, binding.target.runtime.as_str().as_bytes());
        update_slice(&mut hasher, binding.grant_issuer.to_qb64().as_bytes());
        hasher.update([binding.scope.operation.permission as u8]);
        hasher.update(binding.target.generation.to_be_bytes());
        hasher.update(binding.sequence.to_be_bytes());
        hasher.update(binding.authority_revision.to_be_bytes());
        match &binding.forwarding {
            None => hasher.update(0_u64.to_be_bytes()),
            Some(provenance) => {
                let hops = provenance.hops();
                let count = u64::try_from(hops.len()).unwrap_or(u64::MAX);
                hasher.update(count.to_be_bytes());
                for hop in hops {
                    update_slice(&mut hasher, hop.gateway.to_qb64().as_bytes());
                    update_slice(&mut hasher, hop.runtime.as_str().as_bytes());
                }
            }
        }
        update_slice(&mut hasher, protected);
        Ok(finalize_hex(hasher))
    }

    fn check(
        &self,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let invalid = |cause| VerificationFailure::Invalid(InvalidEvidence::Proof(Some(cause)));
        match input.context {
            VerificationContext::InboundRequest { .. } => {
                let binding = request_binding(input.protected)
                    .map_err(|cause| invalid(SimulatedProofError::Envelope(cause)))?;
                self.verify_request_proof(ProofPurpose::Request, binding, input)
            }
            VerificationContext::InboundAdvertisement {
                deployment,
                expected_node,
            } => {
                let advertisement = discovery::decode_advertisement(
                    input.protected,
                    AdvertisementLimits::standard(),
                )
                .map_err(|cause| invalid(SimulatedProofError::Discovery(cause)))?;
                if advertisement.deployment() != deployment
                    || expected_node.is_some_and(|node| advertisement.node() != node)
                {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                self.verify_advertisement_proof(advertisement, input)
            }
            VerificationContext::InboundWithdrawal {
                deployment,
                expected_node,
            } => {
                let withdrawal = discovery::decode_withdrawal(input.protected)
                    .map_err(|cause| invalid(SimulatedProofError::Discovery(cause)))?;
                if &withdrawal.deployment != deployment
                    || expected_node.is_some_and(|node| &withdrawal.node != node)
                {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                self.verify_withdrawal_proof(withdrawal, input)
            }
            VerificationContext::InboundTopicPublication {
                deployment,
                tenant,
                topic,
            } => {
                let decoded = topic::decode_topic_publication(input.protected)
                    .map_err(|cause| invalid(SimulatedProofError::Topic(cause)))?;
                if &decoded.binding.deployment != deployment
                    || &decoded.binding.tenant != tenant
                    || &decoded.binding.topic != topic
                {
                    return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
                }
                self.verify_topic_publication_proof(decoded.binding, input)
            }
            VerificationContext::Expected(subject) => match subject {
                ProofSubject::Request(binding) => {
                    self.verify_request_proof(ProofPurpose::Request, binding.clone(), input)
                }
                ProofSubject::Forward(binding) => {
                    self.verify_request_proof(ProofPurpose::Forward, binding.clone(), input)
                }
                ProofSubject::Reply(binding) => {
                    self.verify_request_proof(ProofPurpose::Reply, binding.clone(), input)
                }
                ProofSubject::Denial(binding) => {
                    self.verify_request_proof(ProofPurpose::Denial, binding.clone(), input)
                }
                ProofSubject::NodeAdvertisement(advertisement) => {
                    self.verify_advertisement_proof(advertisement.clone(), input)
                }
                ProofSubject::AdvertisementWithdrawal(withdrawal) => {
                    self.verify_withdrawal_proof(withdrawal.clone(), input)
                }
                ProofSubject::TopicPublication(binding) => {
                    self.verify_topic_publication_proof(binding.clone(), input)
                }
            },
        }
    }

    fn verify_request_proof(
        &self,
        purpose: ProofPurpose,
        binding: RequestBinding,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let invalid = |cause| VerificationFailure::Invalid(InvalidEvidence::Proof(Some(cause)));
        let expected = self
            .request_proof(purpose, &binding, input.protected)
            .map_err(invalid)?;
        if *expected != *input.proof {
            return Err(invalid(SimulatedProofError::Mismatch));
        }
        let proof = match purpose {
            ProofPurpose::Request => ProofEvidence::Request {
                delegation: delegation(&binding).map_err(invalid)?,
                binding,
            },
            ProofPurpose::Forward => ProofEvidence::Forward(binding),
            ProofPurpose::Reply => ProofEvidence::Reply(binding),
            ProofPurpose::Denial => ProofEvidence::Denial(binding),
            ProofPurpose::NodeAdvertisement
            | ProofPurpose::AdvertisementWithdrawal
            | ProofPurpose::TopicPublication => {
                return Err(invalid(SimulatedProofError::Mismatch));
            }
        };
        Ok(Arc::new(EvidenceClaims {
            epoch: VerificationEpoch(0),
            expires_at: AuthorityTime(u64::MAX),
            proof,
        }))
    }

    fn verify_advertisement_proof(
        &self,
        advertisement: NodeAdvertisement,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let expected =
            self.advertisement_proof(&advertisement, advertisement.node(), input.protected);
        if *expected != *input.proof {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch,
            ))));
        }
        let expires_at = advertisement.expires_at();
        if self.authority_time.0 >= expires_at.0 {
            return Err(VerificationFailure::Stale(None));
        }
        Ok(Arc::new(EvidenceClaims {
            epoch: VerificationEpoch(0),
            expires_at,
            proof: ProofEvidence::NodeAdvertisement(advertisement),
        }))
    }

    fn verify_withdrawal_proof(
        &self,
        withdrawal: AdvertisementWithdrawal,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let expected = self.withdrawal_proof(&withdrawal, &withdrawal.node, input.protected);
        if *expected != *input.proof {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch,
            ))));
        }
        let expires_at = withdrawal.expires_at;
        if self.authority_time.0 >= expires_at.0 {
            return Err(VerificationFailure::Stale(None));
        }
        Ok(Arc::new(EvidenceClaims {
            epoch: VerificationEpoch(0),
            expires_at,
            proof: ProofEvidence::AdvertisementWithdrawal(withdrawal),
        }))
    }

    fn verify_topic_publication_proof(
        &self,
        binding: TopicPublicationBinding,
        input: VerificationInput<'_>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let expected =
            self.topic_publication_proof(&binding, &binding.publisher.node, input.protected);
        if *expected != *input.proof {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch,
            ))));
        }
        let node_principal = PrincipalAid::from(binding.publisher.node.clone());
        let direct_node_binding = binding.publisher.principal == node_principal
            && binding.publisher.actor.controller == node_principal;
        let delegated_binding = self.topic_authority.as_ref().is_some_and(|authority| {
            authority.is_delegated_publisher(
                &binding.publisher.node,
                &binding.publisher.principal,
                &binding.publisher.actor.controller,
            )
        });
        if !direct_node_binding && !delegated_binding {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
        }
        let now = self
            .topic_authority
            .as_ref()
            .and_then(SimulatedTopicAuthority::authority_time)
            .unwrap_or(self.authority_time);
        let expires_at = binding.expires_at;
        if now.0 >= expires_at.0 {
            return Err(VerificationFailure::Stale(None));
        }
        Ok(Arc::new(EvidenceClaims {
            epoch: VerificationEpoch(0),
            expires_at,
            proof: ProofEvidence::TopicPublication(binding),
        }))
    }
}

fn finalize_hex(hasher: Sha256) -> Box<[u8]> {
    let digest = hasher.finalize();
    digest
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            // Writing into a `String` cannot fail.
            let _written = write!(hex, "{byte:02x}");
            hex
        })
        .into_bytes()
        .into_boxed_slice()
}

fn update_slice(hasher: &mut Sha256, bytes: &[u8]) {
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    hasher.update(length.to_be_bytes());
    hasher.update(bytes);
}

fn update_epoch(hasher: &mut Sha256, epoch: DiscoveryEpoch) {
    match epoch {
        DiscoveryEpoch::Volatile => hasher.update([0_u8]),
        DiscoveryEpoch::Fenced(value) => {
            hasher.update([1_u8]);
            hasher.update(value.get().to_be_bytes());
        }
    }
}

/// The one-link delegation from `binding.grant_issuer` to the caller; a
/// self-issued caller (`grant_issuer == caller.principal`) is rooted in
/// `SIMULATED_ROOT` so `DelegationChain` stays acyclic.
fn delegation(binding: &RequestBinding) -> Result<DelegationChain, SimulatedProofError> {
    let issuer = if binding.grant_issuer == binding.caller.principal {
        SIMULATED_ROOT
            .parse::<PrincipalAid>()
            .map_err(SimulatedProofError::Root)?
    } else {
        binding.grant_issuer.clone()
    };
    let grant = DelegationGrant {
        id: SIMULATED_GRANT
            .parse::<GrantId>()
            .map_err(SimulatedProofError::Grant)?,
        deployment: binding.deployment.clone(),
        parent: GrantParent::Root,
        issuer,
        subject: binding.caller.principal.clone(),
        issuer_revision: binding.authority_revision,
        expires_at: AuthorityTime(u64::MAX),
        scopes: BTreeSet::from([binding.scope.clone()]),
    };
    DelegationChain::new(
        vec![grant],
        DelegationLimits {
            depth: NonZeroUsize::MIN,
            scopes_per_grant: NonZeroUsize::MIN,
        },
    )
    .map_err(SimulatedProofError::Delegation)
}

impl MeshIdentity for SimulatedMeshIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        &self.node
    }

    fn deployment(&self) -> &DeploymentId {
        &self.deployment
    }

    fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    fn network(&self) -> &Network {
        &self.network
    }

    fn assurance(&self) -> IdentityAssurance {
        IdentityAssurance::SimulatedTestOnly
    }

    fn grant_issuer(
        &self,
        _target: &NodeAid,
        _protocol: &crate::ports::identity::ProtocolName,
    ) -> PrincipalAid {
        self.grant_issuer
            .clone()
            .unwrap_or_else(|| self.principal())
    }

    fn authority_revision(
        &self,
        _target: &NodeAid,
        _protocol: &crate::ports::identity::ProtocolName,
    ) -> u64 {
        self.authority_revision.load(Ordering::Acquire)
    }

    fn wire_limits(&self) -> MeshWireLimits {
        self.wire_limits
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, SimulatedProofError>> + Send + 'a {
        ready(self.proof_subject(input.subject, input.protected))
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>>>
    + Send
    + 'a {
        ready(self.check(input))
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.denied.contains(request.scope.operation.name.as_str()) {
            Err(AuthorizationDenial::Forbidden)
        } else {
            Ok(())
        }
    }

    fn discovery_epoch(&self) -> DiscoveryEpoch {
        self.topic_authority
            .as_ref()
            .and_then(SimulatedTopicAuthority::discovery_epoch)
            .unwrap_or(self.discovery_epoch)
    }

    fn authority_time(&self) -> AuthorityTime {
        self.topic_authority
            .as_ref()
            .and_then(SimulatedTopicAuthority::authority_time)
            .unwrap_or(self.authority_time)
    }

    fn advertisement_expires_at(&self) -> AuthorityTime {
        self.advertisement_expires_at
    }

    fn route_cache_config(&self) -> RouteCacheConfig {
        self.route_cache_config
    }

    fn authorize_advertisement(
        &self,
        _advertisement: &NodeAdvertisement,
    ) -> Result<(), AuthorizationRefusal> {
        match self.advertisement_policy {
            AdvertisementPolicy::Permit => Ok(()),
            AdvertisementPolicy::Deny => Err(AuthorizationRefusal::Hosting),
        }
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        if self.allowed_redirects.contains(&RedirectEdge {
            from: from.clone(),
            to: to.clone(),
        }) {
            Ok(())
        } else {
            Err(AuthorizationRefusal::Hosting)
        }
    }

    fn query_limits(&self) -> QueryLimits {
        self.query_limits
    }

    fn authorize_hosting(
        &self,
        binding: &RequestBinding,
        expected_epoch: ExpectedEpoch,
    ) -> Result<Option<OwnershipEpoch>, ResponderGrantRefusal> {
        let hosting_epoch = match self.actor_hosting.get(binding.scope.actor.name.as_str()) {
            Some(ActorHostingState::Revoked) => {
                return Err(ResponderGrantRefusal::UnauthorizedHost);
            }
            Some(ActorHostingState::Epoch(epoch)) => Some(*epoch),
            None => self.hosting_epoch.or_else(|| match self.discovery_epoch {
                DiscoveryEpoch::Volatile => None,
                DiscoveryEpoch::Fenced(value) => Some(OwnershipEpoch::new(value)),
            }),
        };
        match (expected_epoch, hosting_epoch) {
            (ExpectedEpoch::Any, current) => Ok(current),
            (ExpectedEpoch::Exact(_) | ExpectedEpoch::AtLeast(_), None) => {
                Err(ResponderGrantRefusal::MissingEpoch)
            }
            (expected, Some(current)) if expected.matches(current) => Ok(Some(current)),
            (expected, Some(offered)) => {
                Err(ResponderGrantRefusal::EpochMismatch { expected, offered })
            }
        }
    }

    fn responder_authority(&self, request: &RequestBinding) -> Option<OwnedResponderAuthority> {
        let key = ResponderGrantKey {
            node: request.target.node.clone(),
            actor: request.scope.actor.name.clone(),
        };
        self.responder_grants
            .get(&key)
            .map(|grant| OwnedResponderAuthority {
                hosting: grant.hosting.clone(),
                controller: grant.controller,
                authoritative_epoch: grant.authoritative_epoch,
            })
    }

    fn authorize_topic(&self, request: &TopicAuthorityRequest) -> Result<(), AuthorizationRefusal> {
        match &self.topic_authority {
            Some(authority) => authority.authorize_local(request),
            None => Ok(()),
        }
    }

    fn authorize_topic_subscribe(
        &self,
        subscriber: &CallerSession,
        topic: &TopicName,
    ) -> Result<(), AuthorizationDenial> {
        match &self.topic_authority {
            Some(authority) => authority.authorize_subscriber(subscriber, topic),
            None => Ok(()),
        }
    }

    fn authorize_inbound_publication(
        &self,
        _claims: &EvidenceClaims,
        binding: &TopicPublicationBinding,
    ) -> Result<(), AuthorizationDenial> {
        match &self.topic_authority {
            Some(authority) => authority.authorize_remote(binding),
            None => Ok(()),
        }
    }

    fn topic_grant_issuer(&self, topic: &TopicName) -> PrincipalAid {
        self.topic_authority
            .as_ref()
            .and_then(|authority| authority.grant_issuer(topic))
            .unwrap_or_else(|| self.principal())
    }

    fn topic_authority_revision(&self, topic: &TopicName) -> u64 {
        self.topic_authority
            .as_ref()
            .and_then(|authority| authority.authority_revision(topic))
            .unwrap_or(0)
    }

    fn topic_publication_expires_at(&self, topic: &TopicName) -> AuthorityTime {
        self.topic_authority
            .as_ref()
            .and_then(|authority| authority.publication_expires_at(topic))
            .unwrap_or_else(|| self.advertisement_expires_at())
    }
}

#[cfg(test)]
#[path = "../../tests/local_whitebox/simulated_mesh_tests.rs"]
mod tests;
