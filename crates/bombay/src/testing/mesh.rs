//! A simulated mesh identity for tests and examples; production refuses it.

use core::fmt::Write as _;
use core::future::{Future, ready};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::domain::wire::topic;
use crate::ports::identity::{
    ActorName, AdvertisementLimits, AdvertisementRoute, AdvertisementWithdrawal, AuthorityTime,
    AuthorizationDenial, AuthorizationRefusal, DelegationChain, DelegationGrant, DelegationLimits,
    DeploymentId, DiscoveryEpoch, EvidenceClaims, ForwardingSupport, GrantId, GrantParent,
    GrantRefusal, HostingGrant, IdentifierError, IdentityAssurance, InvalidEvidence,
    IssuerAuthority, NodeAdvertisement, NodeAid, PrincipalAid, ProofEvidence, ProofPurpose,
    ProofSubject, ProtectionInput, RequestBinding, RouteCacheConfig, TenantId, TopicContract,
    TopicPublicationBinding, VerificationContext, VerificationEpoch, VerificationFailure,
    VerificationInput,
};
use crate::remote::{
    EnvelopeError, ExpectedEpoch, MeshIdentity, Network, OwnedResponderAuthority, OwnershipEpoch,
    QueryLimits, ResponderGrantRefusal, discovery, request_binding,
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
    hosting_epoch: Option<OwnershipEpoch>,
    actor_hosting: BTreeMap<Box<str>, ActorHostingState>,
    responder_grants: BTreeMap<ResponderGrantKey, SimulatedResponderGrant>,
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
            hosting_epoch: None,
            actor_hosting: BTreeMap::new(),
            responder_grants: BTreeMap::new(),
        }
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
        if binding.publisher.principal != node_principal
            || binding.publisher.actor.controller != node_principal
        {
            return Err(VerificationFailure::Invalid(InvalidEvidence::Binding));
        }
        let expires_at = binding.expires_at;
        if self.authority_time.0 >= expires_at.0 {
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

/// The one-link delegation from the target's controller to the caller; a
/// node calling its own actor is delegated by a simulated root.
fn delegation(binding: &RequestBinding) -> Result<DelegationChain, SimulatedProofError> {
    let controller = &binding.scope.actor.controller;
    let issuer = if *controller == binding.caller.principal {
        SIMULATED_ROOT
            .parse::<PrincipalAid>()
            .map_err(SimulatedProofError::Root)?
    } else {
        controller.clone()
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
        self.discovery_epoch
    }

    fn authority_time(&self) -> AuthorityTime {
        self.authority_time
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ports::identity::{
        ActorHost, ActorName, CallerSession, ForwardingProvenance, Operation, OperationName,
        OperationPermission, ProofSubject, ProtocolName, RequestScope, RuntimeSessionId,
        ScopedActorId,
    };
    use crate::remote::CredentialSource;

    const CALLER_AID: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const HOST_AID: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const GATEWAY_AID: &str = "EGdhdGV3YXktMQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    const OTHER_GATEWAY_AID: &str = "EGdhdGV3YXktMgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn sample_identity() -> SimulatedMeshIdentity {
        let network = Network::peer(None, None, CredentialSource::Base64(Box::from("")));
        SimulatedMeshIdentity::new(
            HOST_AID.parse().expect("valid host AID"),
            DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            network,
            0x5eed,
        )
    }

    fn sample_binding(sequence: u64, forwarding: Option<ForwardingProvenance>) -> RequestBinding {
        let host: NodeAid = HOST_AID.parse().expect("valid host AID");
        RequestBinding {
            caller: CallerSession {
                principal: CALLER_AID.parse().expect("valid caller AID"),
                runtime: RuntimeSessionId::try_from(Box::from("caller-rt"))
                    .expect("valid caller runtime"),
            },
            deployment: DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            scope: RequestScope {
                tenant: TenantId::default(),
                actor: ScopedActorId {
                    controller: PrincipalAid::from(host.clone()),
                    name: ActorName::try_from(Box::from("Counter")).expect("valid actor"),
                },
                protocol: ProtocolName::try_from(Box::from("Counter")).expect("valid protocol"),
                operation: Operation {
                    name: OperationName::try_from(Box::from("stop")).expect("valid operation"),
                    permission: OperationPermission::Stop,
                },
            },
            target: ActorHost {
                node: host,
                runtime: RuntimeSessionId::try_from(Box::from("host-rt"))
                    .expect("valid host runtime"),
                generation: 0,
            },
            sequence,
            grant_issuer: CALLER_AID.parse().expect("valid issuer AID"),
            authority_revision: 1,
            forwarding,
        }
    }

    #[test]
    fn denial_proofs_bind_sequence_and_forwarding_provenance_injectively() {
        let identity = sample_identity();
        let bytes = AuthorizationDenial::Forbidden.protected_bytes();
        let seq_zero = sample_binding(0, None);
        let seq_one = sample_binding(1, None);
        let forwarded_one = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-1")).expect("valid gateway runtime"),
            )),
        );
        let forwarded_two = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                OTHER_GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-2")).expect("valid gateway runtime"),
            )),
        );

        let p0 = identity
            .proof_subject(ProofSubject::Denial(&seq_zero), bytes)
            .expect("denial proof for seq 0");
        let p1 = identity
            .proof_subject(ProofSubject::Denial(&seq_one), bytes)
            .expect("denial proof for seq 1");
        let pf1 = identity
            .proof_subject(ProofSubject::Denial(&forwarded_one), bytes)
            .expect("denial proof for gw 1");
        let pf2 = identity
            .proof_subject(ProofSubject::Denial(&forwarded_two), bytes)
            .expect("denial proof for gw 2");

        assert_ne!(p0, p1);
        assert_ne!(p0, pf1);
        assert_ne!(pf1, pf2);

        // Replaying seq=0 denial proof onto seq=1 fails verification.
        let replayed = identity.check(VerificationInput {
            protected: bytes,
            proof: &p0,
            context: VerificationContext::Expected(ProofSubject::Denial(&seq_one)),
        });
        assert!(matches!(
            replayed,
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
    }

    #[test]
    fn forward_proof_requires_provenance_and_verifies_as_forward_evidence() {
        let identity = sample_identity();
        let direct = sample_binding(0, None);
        let missing = identity.proof_subject(ProofSubject::Forward(&direct), b"attestation");
        assert!(matches!(
            missing,
            Err(SimulatedProofError::MissingForwarding)
        ));
        let missing_check = identity.check(VerificationInput {
            protected: b"attestation",
            proof: b"any",
            context: VerificationContext::Expected(ProofSubject::Forward(&direct)),
        });
        assert!(matches!(
            missing_check,
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::MissingForwarding
            ))))
        ));

        let forwarded = sample_binding(
            0,
            Some(ForwardingProvenance::single_hop(
                GATEWAY_AID.parse().expect("valid gateway AID"),
                RuntimeSessionId::try_from(Box::from("gw-1")).expect("valid gateway runtime"),
            )),
        );
        let proof = identity
            .proof_subject(ProofSubject::Forward(&forwarded), b"attestation")
            .expect("forward proof succeeds with provenance");
        let claims = identity
            .check(VerificationInput {
                protected: b"attestation",
                proof: &proof,
                context: VerificationContext::Expected(ProofSubject::Forward(&forwarded)),
            })
            .expect("forward proof verifies");
        assert_eq!(claims.proof, ProofEvidence::Forward(forwarded));
    }

    #[test]
    fn discovery_advertisement_proofs_reject_same_secret_foreign_spoofing() {
        let host = sample_identity();
        let foreign_aid: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
        let foreign = SimulatedMeshIdentity::new(
            foreign_aid,
            DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
            0x5eed,
        );
        let advertisement = crate::ports::identity::NodeAdvertisement::new(
            crate::ports::identity::NodeAdvertisementInput {
                deployment: host.deployment.clone(),
                tenant: host.tenant.clone(),
                node: host.node.clone(),
                runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: crate::ports::identity::DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
                wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                route: crate::ports::identity::AdvertisementRouteInput::Direct {
                    endpoints: vec![
                        crate::ports::identity::AdvertisementEndpoint::try_from(
                            "bombay/v1/mesh-test/host",
                        )
                        .expect("valid endpoint"),
                    ],
                    protocols: vec![],
                    forwarding: crate::ports::identity::ForwardingSupport::Enabled,
                },
                ttl_millis: core::num::NonZeroU64::new(30_000).expect("positive ttl"),
                expires_at: AuthorityTime(500),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid advertisement");
        let encoded_adv = discovery::encode_advertisement(&advertisement).expect("encode adv");

        let authentic_proof = host
            .proof_subject(
                ProofSubject::NodeAdvertisement(&advertisement),
                &encoded_adv,
            )
            .expect("host signs own advertisement");
        let verified = host
            .check(VerificationInput {
                protected: &encoded_adv,
                proof: &authentic_proof,
                context: VerificationContext::InboundAdvertisement {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            })
            .expect("authentic advertisement verifies");
        assert_eq!(verified.advertisement(), Some(&advertisement));
        assert_eq!(verified.expires_at, AuthorityTime(500));

        let spoofed_proof = foreign
            .proof_subject(
                ProofSubject::NodeAdvertisement(&advertisement),
                &encoded_adv,
            )
            .expect("foreign signs with its own node AID");
        assert!(matches!(
            host.check(VerificationInput {
                protected: &encoded_adv,
                proof: &spoofed_proof,
                context: VerificationContext::InboundAdvertisement {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
        assert!(matches!(
            host.check(VerificationInput {
                protected: &encoded_adv,
                proof: &authentic_proof,
                context: VerificationContext::InboundAdvertisement {
                    deployment: &host.deployment,
                    expected_node: Some(&foreign.node),
                },
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
        ));
    }

    #[test]
    fn discovery_withdrawal_proofs_reject_same_secret_foreign_spoofing() {
        let host = sample_identity();
        let foreign_aid: NodeAid = GATEWAY_AID.parse().expect("valid gateway AID");
        let foreign = SimulatedMeshIdentity::new(
            foreign_aid,
            DeploymentId::try_from(Box::from("mesh-test")).expect("valid deployment"),
            Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
            0x5eed,
        );
        let withdrawal = AdvertisementWithdrawal {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: crate::ports::identity::DiscoveryEpoch::Volatile,
                sequence: 1,
            },
            expires_at: AuthorityTime(500),
        };
        let encoded_wd = discovery::encode_withdrawal(&withdrawal).expect("encode withdrawal");
        let authentic_wd = host
            .proof_subject(
                ProofSubject::AdvertisementWithdrawal(&withdrawal),
                &encoded_wd,
            )
            .expect("host signs own withdrawal");
        let verified_wd = host
            .check(VerificationInput {
                protected: &encoded_wd,
                proof: &authentic_wd,
                context: VerificationContext::InboundWithdrawal {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            })
            .expect("authentic withdrawal verifies");
        assert_eq!(verified_wd.withdrawal(), Some(&withdrawal));

        let spoofed_wd = foreign
            .proof_subject(
                ProofSubject::AdvertisementWithdrawal(&withdrawal),
                &encoded_wd,
            )
            .expect("foreign signs withdrawal with its own AID");
        assert!(matches!(
            host.check(VerificationInput {
                protected: &encoded_wd,
                proof: &spoofed_wd,
                context: VerificationContext::InboundWithdrawal {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));
    }

    fn base_adv_input(
        host: &SimulatedMeshIdentity,
    ) -> crate::ports::identity::NodeAdvertisementInput {
        crate::ports::identity::NodeAdvertisementInput {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: crate::ports::identity::AdvertisementRouteInput::Direct {
                endpoints: vec![
                    crate::ports::identity::AdvertisementEndpoint::try_from(
                        "bombay/v1/mesh-test/host",
                    )
                    .expect("valid endpoint"),
                ],
                protocols: vec![],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: core::num::NonZeroU64::new(30_000).expect("nonzero"),
            expires_at: AuthorityTime(500),
        }
    }

    fn build_adv(
        input: crate::ports::identity::NodeAdvertisementInput,
    ) -> crate::ports::identity::NodeAdvertisement {
        crate::ports::identity::NodeAdvertisement::new(input, AdvertisementLimits::standard())
            .expect("valid advertisement")
    }

    #[test]
    fn expected_advertisement_proof_binds_all_fields_injectively() {
        let host = sample_identity();
        let original = build_adv(base_adv_input(&host));
        let protected = discovery::encode_advertisement(&original).expect("encode adv");
        let proof = host
            .proof_subject(ProofSubject::NodeAdvertisement(&original), &protected)
            .expect("sign original");

        let exact = host
            .check(VerificationInput {
                protected: &protected,
                proof: &proof,
                context: VerificationContext::Expected(ProofSubject::NodeAdvertisement(&original)),
            })
            .expect("exact expected advertisement verifies");
        assert_eq!(exact.advertisement(), Some(&original));

        let substituted_advs = [
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: DiscoveryEpoch::Fenced(core::num::NonZeroU64::MIN),
                    sequence: 0,
                },
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 1,
                },
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                wire_version: core::num::NonZeroU64::new(2).expect("nonzero"),
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                route: crate::ports::identity::AdvertisementRouteInput::Direct {
                    endpoints: vec![
                        crate::ports::identity::AdvertisementEndpoint::try_from(
                            "bombay/v1/mesh-test/other",
                        )
                        .expect("valid endpoint"),
                    ],
                    protocols: vec![],
                    forwarding: ForwardingSupport::Disabled,
                },
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                route: crate::ports::identity::AdvertisementRouteInput::Direct {
                    endpoints: vec![
                        crate::ports::identity::AdvertisementEndpoint::try_from(
                            "bombay/v1/mesh-test/host",
                        )
                        .expect("valid endpoint"),
                    ],
                    protocols: vec![],
                    forwarding: ForwardingSupport::Enabled,
                },
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                route: crate::ports::identity::AdvertisementRouteInput::Redirect {
                    target: GATEWAY_AID.parse().expect("valid gateway AID"),
                },
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                ttl_millis: core::num::NonZeroU64::new(60_000).expect("nonzero"),
                ..base_adv_input(&host)
            }),
            build_adv(crate::ports::identity::NodeAdvertisementInput {
                expires_at: AuthorityTime(u64::MAX),
                ..base_adv_input(&host)
            }),
        ];
        for altered in &substituted_advs {
            assert!(matches!(
                host.check(VerificationInput {
                    protected: &protected,
                    proof: &proof,
                    context: VerificationContext::Expected(ProofSubject::NodeAdvertisement(
                        altered
                    )),
                }),
                Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                    SimulatedProofError::Mismatch
                ))))
            ));
        }
    }

    #[test]
    fn expected_withdrawal_proof_binds_version_and_expiry_injectively() {
        let host = sample_identity();
        let wd = AdvertisementWithdrawal {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 1,
            },
            expires_at: AuthorityTime(500),
        };
        let wd_bytes = discovery::encode_withdrawal(&wd).expect("encode wd");
        let wd_proof = host
            .proof_subject(ProofSubject::AdvertisementWithdrawal(&wd), &wd_bytes)
            .expect("sign wd");
        let exact = host
            .check(VerificationInput {
                protected: &wd_bytes,
                proof: &wd_proof,
                context: VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(&wd)),
            })
            .expect("exact expected withdrawal verifies");
        assert_eq!(exact.withdrawal(), Some(&wd));

        for altered_wd in [
            AdvertisementWithdrawal {
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: DiscoveryEpoch::Fenced(core::num::NonZeroU64::MIN),
                    sequence: 1,
                },
                ..wd.clone()
            },
            AdvertisementWithdrawal {
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 2,
                },
                ..wd.clone()
            },
            AdvertisementWithdrawal {
                expires_at: AuthorityTime(u64::MAX),
                ..wd
            },
        ] {
            assert!(matches!(
                host.check(VerificationInput {
                    protected: &wd_bytes,
                    proof: &wd_proof,
                    context: VerificationContext::Expected(ProofSubject::AdvertisementWithdrawal(
                        &altered_wd
                    )),
                }),
                Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                    SimulatedProofError::Mismatch
                ))))
            ));
        }
    }

    #[test]
    fn expired_advertisement_and_withdrawal_fail_verification_as_stale() {
        let host = sample_identity()
            .with_authority_time(AuthorityTime(100))
            .with_advertisement_expires_at(AuthorityTime(100));
        let fresh_verifier = sample_identity().with_authority_time(AuthorityTime(99));
        let adv = NodeAdvertisement::new(
            crate::ports::identity::NodeAdvertisementInput {
                deployment: host.deployment.clone(),
                tenant: host.tenant.clone(),
                node: host.node.clone(),
                runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
                version: crate::ports::identity::AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
                wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                route: crate::ports::identity::AdvertisementRouteInput::Redirect {
                    target: GATEWAY_AID.parse().expect("valid target"),
                },
                ttl_millis: core::num::NonZeroU64::new(30_000).expect("positive ttl"),
                expires_at: host.advertisement_expires_at(),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid adv");
        let adv_bytes = discovery::encode_advertisement(&adv).expect("encode adv");
        let adv_proof = host
            .proof_subject(ProofSubject::NodeAdvertisement(&adv), &adv_bytes)
            .expect("sign adv");

        assert!(
            fresh_verifier
                .check(VerificationInput {
                    protected: &adv_bytes,
                    proof: &adv_proof,
                    context: VerificationContext::InboundAdvertisement {
                        deployment: &host.deployment,
                        expected_node: Some(&host.node),
                    },
                })
                .is_ok(),
            "fresh advertisement before authority_time == expires_at must verify"
        );
        assert!(matches!(
            host.check(VerificationInput {
                protected: &adv_bytes,
                proof: &adv_proof,
                context: VerificationContext::InboundAdvertisement {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            }),
            Err(VerificationFailure::Stale(None))
        ));

        let wd = AdvertisementWithdrawal {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            node: host.node.clone(),
            runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid runtime"),
            version: crate::ports::identity::AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 1,
            },
            expires_at: AuthorityTime(100),
        };
        let wd_bytes = discovery::encode_withdrawal(&wd).expect("encode wd");
        let wd_proof = host
            .proof_subject(ProofSubject::AdvertisementWithdrawal(&wd), &wd_bytes)
            .expect("sign wd");
        assert!(
            fresh_verifier
                .check(VerificationInput {
                    protected: &wd_bytes,
                    proof: &wd_proof,
                    context: VerificationContext::InboundWithdrawal {
                        deployment: &host.deployment,
                        expected_node: Some(&host.node),
                    },
                })
                .is_ok(),
            "fresh withdrawal before authority_time == expires_at must verify"
        );
        assert!(matches!(
            host.check(VerificationInput {
                protected: &wd_bytes,
                proof: &wd_proof,
                context: VerificationContext::InboundWithdrawal {
                    deployment: &host.deployment,
                    expected_node: Some(&host.node),
                },
            }),
            Err(VerificationFailure::Stale(None))
        ));
    }

    fn sample_topic_binding(
        host: &SimulatedMeshIdentity,
        topic: &crate::ports::identity::TopicName,
    ) -> TopicPublicationBinding {
        let node_principal = PrincipalAid::from(host.node.clone());
        TopicPublicationBinding {
            deployment: host.deployment.clone(),
            tenant: host.tenant.clone(),
            topic: topic.clone(),
            contract: TopicContract::ReplayableHistory,
            schema_version: core::num::NonZeroU64::MIN,
            publisher: crate::ports::identity::TopicPublisherId {
                node: host.node.clone(),
                principal: node_principal.clone(),
                runtime: RuntimeSessionId::try_from(Box::from("host-rt")).expect("valid"),
                actor: ScopedActorId {
                    controller: node_principal.clone(),
                    name: ActorName::try_from(Box::from("Orders")).expect("valid"),
                },
            },
            epoch: DiscoveryEpoch::Volatile,
            sequence: 3,
            grant_issuer: node_principal,
            authority_revision: 1,
            expires_at: AuthorityTime(100),
        }
    }

    #[test]
    fn topic_publication_proofs_enforce_signer_principal_scope_and_expiry() {
        let host = sample_identity()
            .with_authority_time(AuthorityTime(50))
            .with_advertisement_expires_at(AuthorityTime(100));
        let foreign = SimulatedMeshIdentity::new(
            GATEWAY_AID.parse().expect("valid foreign AID"),
            host.deployment.clone(),
            Network::peer(None, None, CredentialSource::Base64(Box::from(""))),
            0x5eed,
        )
        .with_authority_time(AuthorityTime(50));
        let topic_name = crate::ports::identity::TopicName::try_from("orders/v1").expect("valid");
        let other_topic = crate::ports::identity::TopicName::try_from("orders/v2").expect("valid");
        let binding = sample_topic_binding(&host, &topic_name);
        let bytes = topic::encode_topic_publication(&binding, &serde_json::json!({"n": 1}))
            .expect("encode");
        let proof = host
            .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
            .expect("sign");
        let inbound = |topic| VerificationContext::InboundTopicPublication {
            deployment: &host.deployment,
            tenant: &host.tenant,
            topic,
        };

        let claims = foreign
            .check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: inbound(&topic_name),
            })
            .expect("authentic topic publication verifies");
        assert_eq!(
            claims.proof,
            ProofEvidence::TopicPublication(binding.clone())
        );
        assert!(matches!(
            foreign.check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: inbound(&other_topic),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
        ));

        let spoofed_proof = foreign
            .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
            .expect("foreign sign");
        assert!(matches!(
            host.check(VerificationInput {
                protected: &bytes,
                proof: &spoofed_proof,
                context: inbound(&topic_name),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));

        let mut spoofed_principal = binding;
        spoofed_principal.publisher.principal = CALLER_AID.parse().expect("valid caller AID");
        let sp_bytes = topic::encode_topic_publication(&spoofed_principal, &serde_json::json!(1))
            .expect("encode");
        let sp_proof = host
            .proof_subject(
                ProofSubject::TopicPublication(&spoofed_principal),
                &sp_bytes,
            )
            .expect("sign");
        assert!(matches!(
            foreign.check(VerificationInput {
                protected: &sp_bytes,
                proof: &sp_proof,
                context: inbound(&topic_name),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
        ));

        let expired_verifier = foreign.with_authority_time(AuthorityTime(100));
        assert!(matches!(
            expired_verifier.check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: inbound(&topic_name),
            }),
            Err(VerificationFailure::Stale(None))
        ));
    }

    #[test]
    fn topic_publication_proofs_check_controller_deployment_tenant_and_expected() {
        let host = sample_identity().with_authority_time(AuthorityTime(99));
        let topic_name = crate::ports::identity::TopicName::try_from("orders/v1").expect("valid");
        let binding = sample_topic_binding(&host, &topic_name);
        let bytes = topic::encode_topic_publication(&binding, &serde_json::json!(1)).expect("enc");
        let proof = host
            .proof_subject(ProofSubject::TopicPublication(&binding), &bytes)
            .expect("sign");

        // authority_time == expires_at - 1 (99 < 100) and Expected context accept.
        assert!(
            host.check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: VerificationContext::Expected(ProofSubject::TopicPublication(&binding)),
            })
            .is_ok()
        );

        // Tampered binding under Expected context fails proof check.
        let mut altered = binding.clone();
        altered.sequence = 99;
        assert!(matches!(
            host.check(VerificationInput {
                protected: &bytes,
                proof: &proof,
                context: VerificationContext::Expected(ProofSubject::TopicPublication(&altered)),
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Proof(Some(
                SimulatedProofError::Mismatch
            ))))
        ));

        // Wrong deployment or wrong tenant rejected with Binding.
        let other_dep = DeploymentId::try_from(Box::from("other-dep")).expect("valid");
        let other_tenant = TenantId::try_from(Box::from("other-tenant")).expect("valid");
        for (dep, tenant) in [
            (&other_dep, &host.tenant),
            (&host.deployment, &other_tenant),
        ] {
            assert!(matches!(
                host.check(VerificationInput {
                    protected: &bytes,
                    proof: &proof,
                    context: VerificationContext::InboundTopicPublication {
                        deployment: dep,
                        tenant,
                        topic: &topic_name,
                    },
                }),
                Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
            ));
        }

        // Spoofed actor.controller != publisher.node rejected with Binding.
        let mut spoofed_ctrl = binding;
        spoofed_ctrl.publisher.actor.controller = CALLER_AID.parse().expect("valid caller AID");
        let sc_bytes =
            topic::encode_topic_publication(&spoofed_ctrl, &serde_json::json!(1)).expect("enc");
        let sc_proof = host
            .proof_subject(ProofSubject::TopicPublication(&spoofed_ctrl), &sc_bytes)
            .expect("sign");
        assert!(matches!(
            host.check(VerificationInput {
                protected: &sc_bytes,
                proof: &sc_proof,
                context: VerificationContext::InboundTopicPublication {
                    deployment: &host.deployment,
                    tenant: &host.tenant,
                    topic: &topic_name,
                },
            }),
            Err(VerificationFailure::Invalid(InvalidEvidence::Binding))
        ));
    }
}
