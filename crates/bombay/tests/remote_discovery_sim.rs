//! Layer 2b deterministic `ClusterSimulator` discovery witnesses (`DISC-01..08`).
//!
//! Runs with zero Tokio runtime and zero live sockets: exercises the real
//! `bombay::remote::discovery` wire codec, `RouteCache`, `check_compatibility`,
//! `SimulatedMeshIdentity`, `HostingGrant`, and `ClusterSimulator` packet
//! delivery/crash schedules.
#![cfg(feature = "remote")]

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use bombay::ports::identity::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRoute, AdvertisementRouteInput, AdvertisementVersion, AdvertisementWithdrawal,
    AuthorityTime, AuthorizationRefusal, CallerSession, CompatibilityRefusal,
    CompatibilityRequirement, DeploymentId, DiscoveryEpoch, ForwardingSupport, HostedActor,
    HostingGrant, IssuerAuthority, NodeAdvertisement, NodeAdvertisementInput, NodeAid, Operation,
    OperationName, OperationPermission, PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput,
    ProtocolName, RequestBinding, RequestScope, RouteCache, RouteCacheConfig, RouteRejectReason,
    RouteResolution, RouteTime, RouteUpdateOutcome, RuntimeSessionId, ScopedActorId, TenantId,
    VerificationContext, VerificationInput, WithdrawalOutcome,
};
use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use bombay::remote::{CredentialSource, MeshIdentity, Network, discovery, json};
use bombay::testing::SimulatedMeshIdentity;
use bombay::testing::sim::{
    ClusterSimulator, HostId, HostInput, HostStep, PacketAction, PacketId, ScenarioEvent,
    ScenarioInput, SimHost,
};

const CALLER: HostId = HostId::new(0);
const HOST_A: HostId = HostId::new(1);
const HOST_B: HostId = HostId::new(2);
const HOST_C: HostId = HostId::new(3);
const ROGUE: HostId = HostId::new(4);

const SECRET: u64 = 0x4750;
const DEPLOYMENT: &str = "disc-sim";
const PROTOCOL: &str = "Counter";
const FRAME_DISCOVERY: u8 = 1;
const FRAME_CALL: u8 = 2;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ActivationState {
    Pending,
    Active,
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct RedirectEdge {
    from: NodeAid,
    to: NodeAid,
}

#[derive(Clone, Debug)]
struct SimHostConfig {
    deployment: DeploymentId,
    tenant: TenantId,
    secret: u64,
    cache_config: RouteCacheConfig,
    allowed_redirects: BTreeSet<RedirectEdge>,
    hosting_policy: HostingPolicy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HostingPolicy {
    Valid,
    Revoked,
}

#[derive(Clone, Debug)]
struct DiscoveryPacket {
    expected_peer: NodeAid,
    protected: Vec<u8>,
    proof: Vec<u8>,
}

#[derive(Clone, Debug)]
struct CallPacket {
    target_node: NodeAid,
    target_runtime: RuntimeSessionId,
    call_id: u64,
}

#[derive(Clone, Debug)]
enum LocalCommand {
    Activate {
        epoch: DiscoveryEpoch,
        wire_version: NonZeroU64,
        schema_version: NonZeroU64,
        route: LocalRouteSpec,
        recipients: Vec<Endpoint>,
    },
    PublishRawAdvertisement {
        to: Endpoint,
        expected_peer: NodeAid,
        protected: Vec<u8>,
        proof: Vec<u8>,
    },
    Withdraw {
        recipients: Vec<Endpoint>,
    },
    ResolveAndCall {
        target: NodeAid,
        schema_version: NonZeroU64,
        call_id: u64,
        peer_endpoints: BTreeMap<NodeAid, Endpoint>,
    },
    ExpireCall {
        target: NodeAid,
        stale_runtime: RuntimeSessionId,
    },
    RevokeHosting,
}

#[derive(Clone, Debug)]
enum LocalRouteSpec {
    Direct,
    Redirect(NodeAid),
}

#[derive(Debug, Eq, PartialEq)]
enum CallDecision {
    Sent {
        resolved_node: NodeAid,
        resolved_runtime: RuntimeSessionId,
    },
    RefusedUnavailable,
    RefusedStale(NodeAid),
    RefusedIncompatible(CompatibilityRefusal),
    RefusedRedirectDenied(AuthorizationRefusal),
    RefusedRedirectLoop(NodeAid),
    RefusedRedirectLimit(usize),
    RedirectNeedsPull(NodeAid),
}

#[derive(Debug, Eq, PartialEq)]
enum SimObservation {
    PublicationBlockedNotActivated,
    AdvertisementPublished {
        node: NodeAid,
        runtime: RuntimeSessionId,
        version: AdvertisementVersion,
    },
    WithdrawalPublished {
        node: NodeAid,
        runtime: RuntimeSessionId,
        version: AdvertisementVersion,
    },
    DiscoveryRejectedVerification,
    DiscoveryAdvertisementOutcome(RouteUpdateOutcome),
    DiscoveryWithdrawalOutcome(WithdrawalOutcome),
    CallAttempt(CallDecision),
    CallAdmitted {
        call_id: u64,
        runtime: RuntimeSessionId,
    },
    CallDeniedByHosting(AuthorizationRefusal),
    CallDroppedStaleRuntime,
    RouteInvalidated(NodeAid),
}

struct DiscoveryHost {
    endpoint: Endpoint,
    identity: SimulatedMeshIdentity,
    cache: RouteCache,
    activation: ActivationState,
    active_advertisement: Option<NodeAdvertisement>,
    allowed_redirects: BTreeSet<RedirectEdge>,
    hosting_policy: HostingPolicy,
    booted_at: Duration,
    last_now: Duration,
}

impl DiscoveryHost {
    fn dummy_network() -> Network {
        Network::peer(None, None, CredentialSource::Base64(Box::from("")))
    }

    fn route_time(&self, authority: AuthorityTime) -> RouteTime {
        let elapsed = self.last_now.saturating_sub(self.booted_at).as_millis();
        RouteTime {
            monotonic_millis: u64::try_from(elapsed).unwrap_or(u64::MAX),
            authority,
        }
    }

    fn node_endpoint_str(&self) -> String {
        format!(
            "bombay/v1/{}/{}",
            self.identity.deployment().as_str(),
            self.endpoint.node().to_qb64()
        )
    }

    fn verify_and_ingest(
        &mut self,
        packet: &DiscoveryPacket,
        authority: AuthorityTime,
    ) -> SimObservation {
        let limits = self.identity.wire_limits();
        if json::check(&packet.protected, &packet.proof, &limits).is_err() {
            return SimObservation::DiscoveryRejectedVerification;
        }
        let Ok(decoded) =
            discovery::decode_discovery_message(&packet.protected, AdvertisementLimits::standard())
        else {
            return SimObservation::DiscoveryRejectedVerification;
        };
        let context = match &decoded {
            discovery::DiscoveryMessage::Advertisement(adv) => {
                if adv.node() != &packet.expected_peer {
                    return SimObservation::DiscoveryRejectedVerification;
                }
                VerificationContext::InboundAdvertisement {
                    deployment: self.identity.deployment(),
                    expected_node: Some(&packet.expected_peer),
                }
            }
            discovery::DiscoveryMessage::Withdrawal(wd) => {
                if wd.node != packet.expected_peer {
                    return SimObservation::DiscoveryRejectedVerification;
                }
                VerificationContext::InboundWithdrawal {
                    deployment: self.identity.deployment(),
                    expected_node: Some(&packet.expected_peer),
                }
            }
        };
        let Ok(claims) = poll_ready(self.identity.verify(VerificationInput {
            protected: &packet.protected,
            proof: &packet.proof,
            context,
        })) else {
            return SimObservation::DiscoveryRejectedVerification;
        };
        let time = self.route_time(authority);
        match (&decoded, &claims.proof) {
            (
                discovery::DiscoveryMessage::Advertisement(adv),
                ProofEvidence::NodeAdvertisement(claimed),
            ) if claimed == adv => {
                if let AdvertisementRoute::Direct(direct) = adv.route() {
                    let expected = format!(
                        "bombay/v1/{}/{}",
                        adv.deployment().as_str(),
                        adv.node().to_qb64()
                    );
                    if !direct
                        .endpoints()
                        .iter()
                        .any(|ep| ep.as_str() == expected.as_str())
                    {
                        return SimObservation::DiscoveryRejectedVerification;
                    }
                }
                let update = self
                    .cache
                    .apply_advertisement(adv.clone(), claims.expires_at, time);
                SimObservation::DiscoveryAdvertisementOutcome(update.outcome)
            }
            (
                discovery::DiscoveryMessage::Withdrawal(wd),
                ProofEvidence::AdvertisementWithdrawal(claimed),
            ) if claimed == wd => {
                let update = self
                    .cache
                    .apply_withdrawal(wd.clone(), claims.expires_at, time);
                SimObservation::DiscoveryWithdrawalOutcome(update.outcome)
            }
            _ => SimObservation::DiscoveryRejectedVerification,
        }
    }

    fn authorize_redirect_path(
        &self,
        addressed: &NodeAid,
        path: &[NodeAid],
    ) -> Result<(), AuthorizationRefusal> {
        let mut previous = addressed;
        for hop in path {
            let direct_edge = RedirectEdge {
                from: previous.clone(),
                to: hop.clone(),
            };
            if !self.allowed_redirects.contains(&direct_edge) {
                return Err(AuthorizationRefusal::Hosting);
            }
            if previous != addressed {
                let root_edge = RedirectEdge {
                    from: addressed.clone(),
                    to: hop.clone(),
                };
                if !self.allowed_redirects.contains(&root_edge) {
                    return Err(AuthorizationRefusal::Hosting);
                }
            }
            previous = hop;
        }
        Ok(())
    }

    fn check_hosting_authority(
        &self,
        packet: &CallPacket,
        now: AuthorityTime,
    ) -> Result<(), AuthorizationRefusal> {
        let controller = PrincipalAid::from(self.endpoint.node().clone());
        let actor = ScopedActorId {
            controller: controller.clone(),
            name: ActorName::try_from(Box::<str>::from(PROTOCOL)).expect("valid actor"),
        };
        let protocol = ProtocolName::try_from(Box::<str>::from(PROTOCOL)).expect("valid protocol");
        let binding = RequestBinding {
            caller: CallerSession {
                principal: controller.clone(),
                runtime: RuntimeSessionId::try_from(Box::<str>::from("sim-caller"))
                    .expect("valid caller runtime"),
            },
            deployment: self.identity.deployment().clone(),
            scope: RequestScope {
                tenant: self.identity.tenant().clone(),
                actor: actor.clone(),
                protocol,
                operation: Operation {
                    name: OperationName::try_from(Box::<str>::from("increment"))
                        .expect("valid operation"),
                    permission: OperationPermission::Send,
                },
            },
            target: ActorHost {
                node: packet.target_node.clone(),
                runtime: packet.target_runtime.clone(),
                generation: 0,
            },
            sequence: packet.call_id,
            grant_issuer: controller,
            authority_revision: 1,
            forwarding: None,
        };
        let grant = HostingGrant {
            deployment: self.identity.deployment().clone(),
            target: HostedActor {
                actor,
                placement: ActorHost {
                    node: self.endpoint.node().clone(),
                    runtime: self.endpoint.session().clone(),
                    generation: 0,
                },
            },
            controller_revision: 1,
            expires_at: AuthorityTime(u64::MAX),
        };
        let issuer_authority = match self.hosting_policy {
            HostingPolicy::Valid => IssuerAuthority::Active { revision: 1 },
            HostingPolicy::Revoked => IssuerAuthority::Revoked,
        };
        grant.authorize(&binding, &issuer_authority, now)
    }
}

impl SimHost for DiscoveryHost {
    type Config = SimHostConfig;
    type Input = LocalCommand;
    type Observation = SimObservation;
    type StartupError = Infallible;

    fn boot(config: &Self::Config, endpoint: &Endpoint, now: Duration) -> Result<Self, Infallible> {
        let mut identity = SimulatedMeshIdentity::new(
            endpoint.node().clone(),
            config.deployment.clone(),
            Self::dummy_network(),
            config.secret,
        );
        for edge in &config.allowed_redirects {
            identity = identity.allow_redirect(edge.from.clone(), edge.to.clone());
        }
        let cache = RouteCache::new(
            config.deployment.clone(),
            config.tenant.clone(),
            config.cache_config,
        );
        Ok(Self {
            endpoint: endpoint.clone(),
            identity,
            cache,
            activation: ActivationState::Pending,
            active_advertisement: None,
            allowed_redirects: config.allowed_redirects.clone(),
            hosting_policy: config.hosting_policy,
            booted_at: now,
            last_now: now,
        })
    }

    fn advance(&mut self, input: HostInput<LocalCommand>, step: &mut HostStep<'_, SimObservation>) {
        match input {
            HostInput::Tick(now) => {
                self.last_now = now;
            }
            HostInput::Packet { datagram, .. } => {
                self.handle_packet(&datagram, step);
            }
            HostInput::Local(command) => {
                self.handle_local(command, step);
            }
        }
    }
}

impl DiscoveryHost {
    fn handle_packet(&mut self, datagram: &Datagram, step: &mut HostStep<'_, SimObservation>) {
        let bytes = datagram.protected();
        let Some((&tag, body)) = bytes.split_first() else {
            return;
        };
        match tag {
            FRAME_DISCOVERY => {
                let packet = decode_discovery_frame(body, datagram.proof());
                let obs = self.verify_and_ingest(&packet, step.authority());
                step.observe(obs);
            }
            FRAME_CALL => {
                let packet = decode_call_frame(body);
                if &packet.target_node != self.endpoint.node()
                    || &packet.target_runtime != self.endpoint.session()
                {
                    step.observe(SimObservation::CallDroppedStaleRuntime);
                    return;
                }
                match self.check_hosting_authority(&packet, step.authority()) {
                    Ok(()) => step.observe(SimObservation::CallAdmitted {
                        call_id: packet.call_id,
                        runtime: packet.target_runtime,
                    }),
                    Err(refusal) => step.observe(SimObservation::CallDeniedByHosting(refusal)),
                }
            }
            _ => {}
        }
    }

    fn handle_local(&mut self, command: LocalCommand, step: &mut HostStep<'_, SimObservation>) {
        match command {
            LocalCommand::Activate {
                epoch,
                wire_version,
                schema_version,
                route,
                recipients,
            } => self.handle_activate(epoch, wire_version, schema_version, route, recipients, step),
            LocalCommand::PublishRawAdvertisement {
                to,
                expected_peer,
                protected,
                proof,
            } => {
                let datagram = encode_discovery_datagram(&DiscoveryPacket {
                    expected_peer,
                    protected,
                    proof,
                });
                let handoff = step.try_send(&to, datagram);
                assert!(matches!(handoff, Handoff::Enqueued));
            }
            LocalCommand::Withdraw { recipients } => self.handle_withdraw(recipients, step),
            LocalCommand::ResolveAndCall {
                target,
                schema_version,
                call_id,
                peer_endpoints,
            } => {
                self.handle_resolve_and_call(
                    &target,
                    schema_version,
                    call_id,
                    &peer_endpoints,
                    step,
                );
            }
            LocalCommand::ExpireCall {
                target,
                stale_runtime,
            } => {
                self.cache.invalidate(&target, &stale_runtime);
                step.observe(SimObservation::RouteInvalidated(target));
            }
            LocalCommand::RevokeHosting => {
                self.hosting_policy = HostingPolicy::Revoked;
            }
        }
    }

    fn handle_activate(
        &mut self,
        epoch: DiscoveryEpoch,
        wire_version: NonZeroU64,
        schema_version: NonZeroU64,
        route: LocalRouteSpec,
        recipients: Vec<Endpoint>,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        self.activation = ActivationState::Active;
        let route_input = match route {
            LocalRouteSpec::Direct => AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from(self.node_endpoint_str().as_str())
                        .expect("valid endpoint"),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol: ProtocolName::try_from(Box::<str>::from(PROTOCOL))
                        .expect("valid protocol"),
                    schema_version,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            LocalRouteSpec::Redirect(target) => AdvertisementRouteInput::Redirect { target },
        };
        let advertisement = NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: self.identity.deployment().clone(),
                tenant: self.identity.tenant().clone(),
                node: self.endpoint.node().clone(),
                runtime: self.endpoint.session().clone(),
                version: AdvertisementVersion { epoch, sequence: 0 },
                wire_version,
                route: route_input,
                ttl_millis: NonZeroU64::new(30_000).expect("positive ttl"),
                expires_at: AuthorityTime(u64::MAX),
            },
            AdvertisementLimits::standard(),
        )
        .expect("valid sim advertisement");
        let protected =
            discovery::encode_advertisement(&advertisement).expect("encode advertisement");
        let proof = poll_ready(self.identity.protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::NodeAdvertisement(&advertisement),
        }))
        .expect("sign advertisement");
        let datagram = encode_discovery_datagram(&DiscoveryPacket {
            expected_peer: self.endpoint.node().clone(),
            protected,
            proof: proof.into_vec(),
        });
        for recipient in recipients {
            let handoff = step.try_send(&recipient, datagram.clone());
            assert!(matches!(handoff, Handoff::Enqueued));
        }
        let version = advertisement.version();
        self.active_advertisement = Some(advertisement);
        step.observe(SimObservation::AdvertisementPublished {
            node: self.endpoint.node().clone(),
            runtime: self.endpoint.session().clone(),
            version,
        });
    }

    fn handle_withdraw(
        &mut self,
        recipients: Vec<Endpoint>,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        if self.activation != ActivationState::Active {
            step.observe(SimObservation::PublicationBlockedNotActivated);
            return;
        }
        let Some(advertisement) = self.active_advertisement.take() else {
            return;
        };
        let next_version = advertisement
            .version()
            .next_sequence()
            .expect("sequence does not overflow");
        let withdrawal = AdvertisementWithdrawal {
            deployment: advertisement.deployment().clone(),
            tenant: advertisement.tenant().clone(),
            node: advertisement.node().clone(),
            runtime: advertisement.runtime().clone(),
            version: next_version,
            expires_at: AuthorityTime(u64::MAX),
        };
        let protected = discovery::encode_withdrawal(&withdrawal).expect("encode withdrawal");
        let proof = poll_ready(self.identity.protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::AdvertisementWithdrawal(&withdrawal),
        }))
        .expect("sign withdrawal");
        let datagram = encode_discovery_datagram(&DiscoveryPacket {
            expected_peer: withdrawal.node.clone(),
            protected,
            proof: proof.into_vec(),
        });
        for recipient in recipients {
            let handoff = step.try_send(&recipient, datagram.clone());
            assert!(matches!(handoff, Handoff::Enqueued));
        }
        step.observe(SimObservation::WithdrawalPublished {
            node: withdrawal.node,
            runtime: withdrawal.runtime,
            version: withdrawal.version,
        });
    }

    fn handle_resolve_and_call(
        &mut self,
        target: &NodeAid,
        schema_version: NonZeroU64,
        call_id: u64,
        peer_endpoints: &BTreeMap<NodeAid, Endpoint>,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        let proto = ProtocolName::try_from(Box::<str>::from(PROTOCOL)).expect("valid protocol");
        let requirement = CompatibilityRequirement {
            deployment: self.identity.deployment(),
            tenant: self.identity.tenant(),
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            protocol: &proto,
            schema_version,
        };
        let time = self.route_time(step.authority());
        let decision = match self.cache.resolve(target, &requirement, time) {
            RouteResolution::Ready {
                advertisement,
                redirect_path,
            } => match self.authorize_redirect_path(target, &redirect_path) {
                Ok(()) => {
                    let resolved_node = advertisement.node().clone();
                    let resolved_runtime = advertisement.runtime().clone();
                    let dest = peer_endpoints
                        .get(&resolved_node)
                        .expect("known peer endpoint");
                    let frame = encode_call_frame(&CallPacket {
                        target_node: resolved_node.clone(),
                        target_runtime: resolved_runtime.clone(),
                        call_id,
                    });
                    let handoff = step.try_send(
                        dest,
                        Datagram::new(Arc::from(frame), Arc::from(&b"call"[..])),
                    );
                    assert!(matches!(handoff, Handoff::Enqueued));
                    CallDecision::Sent {
                        resolved_node,
                        resolved_runtime,
                    }
                }
                Err(refusal) => CallDecision::RefusedRedirectDenied(refusal),
            },
            RouteResolution::Redirect {
                target: next,
                redirect_path,
                ..
            } => match self.authorize_redirect_path(target, &redirect_path) {
                Ok(()) => CallDecision::RedirectNeedsPull(next.clone()),
                Err(refusal) => CallDecision::RefusedRedirectDenied(refusal),
            },
            RouteResolution::Unavailable => CallDecision::RefusedUnavailable,
            RouteResolution::StaleRoute { node, .. } => CallDecision::RefusedStale(node.clone()),
            RouteResolution::Incompatible(refusal) => CallDecision::RefusedIncompatible(refusal),
            RouteResolution::RedirectLoop { repeated } => {
                CallDecision::RefusedRedirectLoop(repeated.clone())
            }
            RouteResolution::RedirectLimitExceeded { hops } => {
                CallDecision::RefusedRedirectLimit(hops)
            }
        };
        step.observe(SimObservation::CallAttempt(decision));
    }
}

fn poll_ready<F: core::future::Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut pinned = pin!(future);
    match pinned.as_mut().poll(&mut context) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("simulated identity future must resolve immediately"),
    }
}

fn encode_len_prefixed(out: &mut Vec<u8>, slice: &[u8]) {
    let len = u32::try_from(slice.len()).expect("slice fits u32");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(slice);
}

fn take_len_prefixed<'a>(cursor: &mut &'a [u8]) -> &'a [u8] {
    let (len_bytes, rest) = cursor.split_at(4);
    let len = usize::try_from(u32::from_be_bytes(len_bytes.try_into().expect("4 bytes")))
        .expect("fits usize");
    let (slice, tail) = rest.split_at(len);
    *cursor = tail;
    slice
}

fn encode_discovery_datagram(packet: &DiscoveryPacket) -> Datagram {
    let mut out = Vec::new();
    out.push(FRAME_DISCOVERY);
    encode_len_prefixed(&mut out, packet.expected_peer.to_qb64().as_bytes());
    encode_len_prefixed(&mut out, &packet.protected);
    Datagram::new(Arc::from(out), Arc::from(packet.proof.as_slice()))
}

fn decode_discovery_frame(mut cursor: &[u8], proof: &[u8]) -> DiscoveryPacket {
    let peer_str = core::str::from_utf8(take_len_prefixed(&mut cursor)).expect("valid utf8 aid");
    let expected_peer = peer_str.parse::<NodeAid>().expect("valid NodeAid");
    let protected = take_len_prefixed(&mut cursor).to_vec();
    assert_eq!(cursor, b"");
    DiscoveryPacket {
        expected_peer,
        protected,
        proof: proof.to_vec(),
    }
}

fn encode_call_frame(packet: &CallPacket) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(FRAME_CALL);
    encode_len_prefixed(&mut out, packet.target_node.to_qb64().as_bytes());
    encode_len_prefixed(&mut out, packet.target_runtime.as_str().as_bytes());
    out.extend_from_slice(&packet.call_id.to_be_bytes());
    out
}

fn decode_call_frame(mut cursor: &[u8]) -> CallPacket {
    let node_str = core::str::from_utf8(take_len_prefixed(&mut cursor)).expect("valid utf8 aid");
    let rt_str = core::str::from_utf8(take_len_prefixed(&mut cursor)).expect("valid utf8 rt");
    let call_id = u64::from_be_bytes(cursor.try_into().expect("8-byte call_id"));
    CallPacket {
        target_node: node_str.parse().expect("valid NodeAid"),
        target_runtime: RuntimeSessionId::try_from(Box::<str>::from(rt_str))
            .expect("valid runtime"),
        call_id,
    }
}

fn default_config(allowed_redirects: BTreeSet<RedirectEdge>) -> SimHostConfig {
    SimHostConfig {
        deployment: DeploymentId::try_from(Box::<str>::from(DEPLOYMENT)).expect("valid deployment"),
        tenant: TenantId::default(),
        secret: SECRET,
        cache_config: RouteCacheConfig::standard(),
        allowed_redirects,
        hosting_policy: HostingPolicy::Valid,
    }
}

fn make_sim(configs: Vec<SimHostConfig>) -> ClusterSimulator<DiscoveryHost> {
    ClusterSimulator::new(configs, NonZeroUsize::new(32).expect("positive capacity"))
        .expect("valid cluster simulator")
}

fn start_host(sim: &mut ClusterSimulator<DiscoveryHost>, host: HostId) -> Endpoint {
    let events = sim.advance(ScenarioInput::Start(host)).expect("start host");
    let [ScenarioEvent::Started { endpoint, .. }] = events.as_slice() else {
        panic!("expected Started event, got {events:?}");
    };
    endpoint.clone()
}

fn single_packet(events: &[ScenarioEvent<SimObservation>]) -> PacketId {
    let packets = collect_packets(events);
    let [packet] = packets.as_slice() else {
        panic!("expected exactly one packet, got {packets:?}");
    };
    *packet
}

fn collect_packets(events: &[ScenarioEvent<SimObservation>]) -> Vec<PacketId> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .collect()
}

fn observations(events: &[ScenarioEvent<SimObservation>]) -> Vec<&SimObservation> {
    events
        .iter()
        .filter_map(|event| match event {
            ScenarioEvent::Observed { observation, .. } => Some(observation),
            _ => None,
        })
        .collect()
}

fn deliver_packet(
    sim: &mut ClusterSimulator<DiscoveryHost>,
    packet: PacketId,
) -> Vec<ScenarioEvent<SimObservation>> {
    sim.advance(ScenarioInput::Packet {
        id: packet,
        action: PacketAction::Deliver,
    })
    .expect("deliver packet")
}

fn activate_host(
    sim: &mut ClusterSimulator<DiscoveryHost>,
    host: HostId,
    epoch: DiscoveryEpoch,
    route: LocalRouteSpec,
    recipient: &Endpoint,
) -> PacketId {
    let events = sim
        .advance(ScenarioInput::Local {
            host,
            input: LocalCommand::Activate {
                epoch,
                wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
                schema_version: NonZeroU64::MIN,
                route,
                recipients: vec![recipient.clone()],
            },
        })
        .expect("activate host");
    single_packet(&events)
}

fn activate_and_deliver(
    sim: &mut ClusterSimulator<DiscoveryHost>,
    host: HostId,
    epoch: DiscoveryEpoch,
    route: LocalRouteSpec,
    recipient: &Endpoint,
) -> Vec<ScenarioEvent<SimObservation>> {
    let packet = activate_host(sim, host, epoch, route, recipient);
    deliver_packet(sim, packet)
}

fn resolve_and_call(
    sim: &mut ClusterSimulator<DiscoveryHost>,
    target: &NodeAid,
    schema_version: NonZeroU64,
    call_id: u64,
    peers: &BTreeMap<NodeAid, Endpoint>,
) -> Vec<ScenarioEvent<SimObservation>> {
    sim.advance(ScenarioInput::Local {
        host: CALLER,
        input: LocalCommand::ResolveAndCall {
            target: target.clone(),
            schema_version,
            call_id,
            peer_endpoints: peers.clone(),
        },
    })
    .expect("resolve and call")
}

fn make_rogue_signer(rogue: &Endpoint) -> SimulatedMeshIdentity {
    SimulatedMeshIdentity::new(
        rogue.node().clone(),
        DeploymentId::try_from(Box::<str>::from(DEPLOYMENT)).expect("valid deployment"),
        DiscoveryHost::dummy_network(),
        SECRET,
    )
}

fn forged_advertisement(victim: &Endpoint, rogue: &SimulatedMeshIdentity) -> (Vec<u8>, Vec<u8>) {
    let adv = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: DeploymentId::try_from(Box::<str>::from(DEPLOYMENT))
                .expect("valid deployment"),
            tenant: TenantId::default(),
            node: victim.node().clone(),
            runtime: RuntimeSessionId::try_from(Box::<str>::from("rogue-rt"))
                .expect("valid runtime"),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(99).expect("nonzero")),
                sequence: 0,
            },
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from(
                        format!("bombay/v1/{DEPLOYMENT}/{}", victim.node().to_qb64()).as_str(),
                    )
                    .expect("valid endpoint"),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol: ProtocolName::try_from(Box::<str>::from(PROTOCOL))
                        .expect("valid protocol"),
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: NonZeroU64::new(30_000).expect("nonzero"),
            expires_at: AuthorityTime(u64::MAX),
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid spoofed adv");
    let protected = discovery::encode_advertisement(&adv).expect("encode spoof");
    let proof = poll_ready(rogue.protect(ProtectionInput {
        protected: &protected,
        subject: ProofSubject::NodeAdvertisement(&adv),
    }))
    .expect("rogue signs with own AID");
    (protected, proof.into_vec())
}

fn forged_withdrawal(victim: &Endpoint, rogue: &SimulatedMeshIdentity) -> (Vec<u8>, Vec<u8>) {
    let wd = AdvertisementWithdrawal {
        deployment: DeploymentId::try_from(Box::<str>::from(DEPLOYMENT)).expect("valid deployment"),
        tenant: TenantId::default(),
        node: victim.node().clone(),
        runtime: victim.session().clone(),
        version: AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(1).expect("nonzero")),
            sequence: 1,
        },
        expires_at: AuthorityTime(u64::MAX),
    };
    let protected = discovery::encode_withdrawal(&wd).expect("encode wd");
    let proof = poll_ready(rogue.protect(ProtectionInput {
        protected: &protected,
        subject: ProofSubject::AdvertisementWithdrawal(&wd),
    }))
    .expect("rogue signs withdrawal with own AID");
    (protected, proof.into_vec())
}

#[test]
fn disc02_07_post_activation_gating_and_foreign_aid_spoof_rejection() {
    let mut sim = make_sim(vec![
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
    ]);
    let caller = start_host(&mut sim, CALLER);
    let host_a = start_host(&mut sim, HOST_A);
    let rogue = start_host(&mut sim, ROGUE);
    let peers = BTreeMap::from([(host_a.node().clone(), host_a.clone())]);

    // DISC-02: before HOST_A activates, caller has no route and emits zero packets.
    let pre_act = resolve_and_call(&mut sim, host_a.node(), NonZeroU64::MIN, 1, &peers);
    assert_eq!(collect_packets(&pre_act), []);
    assert_eq!(
        observations(&pre_act),
        vec![&SimObservation::CallAttempt(
            CallDecision::RefusedUnavailable
        )]
    );

    let delivered = activate_and_deliver(
        &mut sim,
        HOST_A,
        DiscoveryEpoch::Fenced(NonZeroU64::new(1).expect("nonzero")),
        LocalRouteSpec::Direct,
        &caller,
    );
    assert_eq!(
        observations(&delivered),
        vec![&SimObservation::DiscoveryAdvertisementOutcome(
            RouteUpdateOutcome::Accepted
        )]
    );

    // DISC-07: ROGUE (same shared secret, distinct AID) forges adv & withdrawal claiming HOST_A.
    let rogue_signer = make_rogue_signer(&rogue);
    for (protected, proof) in [
        forged_advertisement(&host_a, &rogue_signer),
        forged_withdrawal(&host_a, &rogue_signer),
    ] {
        let sent = sim
            .advance(ScenarioInput::Local {
                host: ROGUE,
                input: LocalCommand::PublishRawAdvertisement {
                    to: caller.clone(),
                    expected_peer: host_a.node().clone(),
                    protected,
                    proof,
                },
            })
            .expect("rogue sends spoof");
        let delivered_spoof = deliver_packet(&mut sim, single_packet(&sent));
        assert_eq!(
            observations(&delivered_spoof),
            vec![&SimObservation::DiscoveryRejectedVerification]
        );
    }
}

#[test]
fn disc05_08_fenced_epoch_supersession_replay_rejection_and_hosting_revocation() {
    let mut sim = make_sim(vec![
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
    ]);
    let caller = start_host(&mut sim, CALLER);
    let host_a_v1 = start_host(&mut sim, HOST_A);

    let adv_v1_pkt = activate_host(
        &mut sim,
        HOST_A,
        DiscoveryEpoch::Fenced(NonZeroU64::new(1).expect("nonzero")),
        LocalRouteSpec::Direct,
        &caller,
    );
    let adv_v1_copy = match sim
        .advance(ScenarioInput::Packet {
            id: adv_v1_pkt,
            action: PacketAction::Duplicate,
        })
        .expect("duplicate v1 adv")
        .as_slice()
    {
        [ScenarioEvent::Duplicated { copy, .. }] => *copy,
        other => panic!("expected Duplicated, got {other:?}"),
    };
    assert_eq!(
        observations(&deliver_packet(&mut sim, adv_v1_pkt)),
        vec![&SimObservation::DiscoveryAdvertisementOutcome(
            RouteUpdateOutcome::Accepted
        )]
    );

    // DISC-08: HOST_A crashes unwithdrawn, restarts with Fenced(2) -> supersedes Fenced(1).
    let _ = sim
        .advance(ScenarioInput::Crash(HOST_A))
        .expect("crash host_a v1");
    let host_a_v2 = start_host(&mut sim, HOST_A);
    assert_ne!(host_a_v1.session(), host_a_v2.session());
    let peers = BTreeMap::from([(host_a_v2.node().clone(), host_a_v2.clone())]);

    let delivered_v2 = activate_and_deliver(
        &mut sim,
        HOST_A,
        DiscoveryEpoch::Fenced(NonZeroU64::new(2).expect("nonzero")),
        LocalRouteSpec::Direct,
        &caller,
    );
    assert_eq!(
        observations(&delivered_v2),
        vec![&SimObservation::DiscoveryAdvertisementOutcome(
            RouteUpdateOutcome::Accepted
        )]
    );
    assert_eq!(
        observations(&deliver_packet(&mut sim, adv_v1_copy)),
        vec![&SimObservation::DiscoveryAdvertisementOutcome(
            RouteUpdateOutcome::Rejected(RouteRejectReason::StaleVersion)
        )]
    );

    let call_v2 = resolve_and_call(&mut sim, host_a_v2.node(), NonZeroU64::MIN, 2, &peers);
    assert_eq!(
        observations(&call_v2),
        vec![&SimObservation::CallAttempt(CallDecision::Sent {
            resolved_node: host_a_v2.node().clone(),
            resolved_runtime: host_a_v2.session().clone(),
        })]
    );
    let admitted = deliver_packet(&mut sim, single_packet(&call_v2));
    assert_eq!(
        observations(&admitted),
        vec![&SimObservation::CallAdmitted {
            call_id: 2,
            runtime: host_a_v2.session().clone(),
        }]
    );

    // DISC-05: Revoking HOST_A's HostingGrant still denies inbound admission despite valid cache.
    let _ = sim
        .advance(ScenarioInput::Local {
            host: HOST_A,
            input: LocalCommand::RevokeHosting,
        })
        .expect("revoke hosting");
    let call_after_revoke =
        resolve_and_call(&mut sim, host_a_v2.node(), NonZeroU64::MIN, 3, &peers);
    let denied = deliver_packet(&mut sim, single_packet(&call_after_revoke));
    assert_eq!(
        observations(&denied),
        vec![&SimObservation::CallDeniedByHosting(
            AuthorizationRefusal::Hosting
        )]
    );
}

#[test]
fn disc03_06_schema_compatibility_and_redirect_default_deny_and_hop_limit() {
    let mut sim = make_sim(vec![
        SimHostConfig {
            cache_config: RouteCacheConfig {
                max_redirects: NonZeroUsize::new(1).expect("nonzero"),
                ..RouteCacheConfig::standard()
            },
            ..default_config(BTreeSet::new())
        },
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
    ]);
    let caller = start_host(&mut sim, CALLER);
    let host_a = start_host(&mut sim, HOST_A);
    let host_b = start_host(&mut sim, HOST_B);
    let host_c = start_host(&mut sim, HOST_C);
    let peers = BTreeMap::from([
        (host_a.node().clone(), host_a.clone()),
        (host_b.node().clone(), host_b.clone()),
        (host_c.node().clone(), host_c.clone()),
    ]);

    // DISC-03: schema_version mismatch refuses pre-send with zero packets.
    let _ = activate_and_deliver(
        &mut sim,
        HOST_B,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Direct,
        &caller,
    );
    let incompatible = resolve_and_call(
        &mut sim,
        host_b.node(),
        NonZeroU64::new(2).expect("nonzero"),
        10,
        &peers,
    );
    assert_eq!(collect_packets(&incompatible), []);
    assert_eq!(
        observations(&incompatible),
        vec![&SimObservation::CallAttempt(
            CallDecision::RefusedIncompatible(CompatibilityRefusal::SchemaVersionMismatch {
                expected: NonZeroU64::new(2).expect("nonzero"),
                advertised: NonZeroU64::MIN,
            })
        )]
    );

    // DISC-06: HOST_A -> HOST_B redirect refuses RedirectDenied by default.
    let _ = activate_and_deliver(
        &mut sim,
        HOST_A,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Redirect(host_b.node().clone()),
        &caller,
    );
    let denied_redirect = resolve_and_call(&mut sim, host_a.node(), NonZeroU64::MIN, 11, &peers);
    assert_eq!(collect_packets(&denied_redirect), []);
    assert_eq!(
        observations(&denied_redirect),
        vec![&SimObservation::CallAttempt(
            CallDecision::RefusedRedirectDenied(AuthorizationRefusal::Hosting)
        )]
    );

    // DISC-06: HOST_C -> HOST_A -> HOST_B exceeds max_redirects = 1.
    let _ = activate_and_deliver(
        &mut sim,
        HOST_C,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Redirect(host_a.node().clone()),
        &caller,
    );
    let limit_exceeded = resolve_and_call(&mut sim, host_c.node(), NonZeroU64::MIN, 12, &peers);
    assert_eq!(collect_packets(&limit_exceeded), []);
    assert_eq!(
        observations(&limit_exceeded),
        vec![&SimObservation::CallAttempt(
            CallDecision::RefusedRedirectLimit(2)
        )]
    );
}

#[test]
fn disc07_graceful_withdrawal_vs_unwithdrawn_crash_invalidation_and_recovery() {
    let mut sim = make_sim(vec![
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
        default_config(BTreeSet::new()),
    ]);
    let caller = start_host(&mut sim, CALLER);
    let host_b = start_host(&mut sim, HOST_B);
    let peers = BTreeMap::from([(host_b.node().clone(), host_b.clone())]);

    let _ = activate_and_deliver(
        &mut sim,
        HOST_B,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Direct,
        &caller,
    );

    // Graceful withdrawal transitions HOST_B to Withdrawn -> RefusedUnavailable.
    let wd_b = sim
        .advance(ScenarioInput::Local {
            host: HOST_B,
            input: LocalCommand::Withdraw {
                recipients: vec![caller.clone()],
            },
        })
        .expect("host_b withdraws");
    assert_eq!(
        observations(&deliver_packet(&mut sim, single_packet(&wd_b))),
        vec![&SimObservation::DiscoveryWithdrawalOutcome(
            WithdrawalOutcome::Withdrawn
        )]
    );
    let after_wd = resolve_and_call(&mut sim, host_b.node(), NonZeroU64::MIN, 13, &peers);
    assert_eq!(collect_packets(&after_wd), []);
    assert_eq!(
        observations(&after_wd),
        vec![&SimObservation::CallAttempt(
            CallDecision::RefusedUnavailable
        )]
    );

    // Unwithdrawn crash + Uncertain invalidation -> StaleRoute -> healthy re-discovery!
    let _ = sim
        .advance(ScenarioInput::Crash(HOST_B))
        .expect("crash host_b");
    let host_b_v2 = start_host(&mut sim, HOST_B);
    let _ = activate_and_deliver(
        &mut sim,
        HOST_B,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Direct,
        &caller,
    );
    let _ = sim
        .advance(ScenarioInput::Crash(HOST_B))
        .expect("unwithdrawn crash host_b_v2");
    let _ = sim
        .advance(ScenarioInput::Local {
            host: CALLER,
            input: LocalCommand::ExpireCall {
                target: host_b_v2.node().clone(),
                stale_runtime: host_b_v2.session().clone(),
            },
        })
        .expect("invalidate stale route");
    let stale_check = resolve_and_call(&mut sim, host_b_v2.node(), NonZeroU64::MIN, 14, &peers);
    assert_eq!(collect_packets(&stale_check), []);
    assert_eq!(
        observations(&stale_check),
        vec![&SimObservation::CallAttempt(CallDecision::RefusedStale(
            host_b_v2.node().clone()
        ))]
    );

    // Restart HOST_B (v3) -> fresh Volatile runtime supersedes Invalidated slot and admits calls.
    let host_b_v3 = start_host(&mut sim, HOST_B);
    let peers_v3 = BTreeMap::from([(host_b_v3.node().clone(), host_b_v3.clone())]);
    let delivered_v3 = activate_and_deliver(
        &mut sim,
        HOST_B,
        DiscoveryEpoch::Volatile,
        LocalRouteSpec::Direct,
        &caller,
    );
    assert_eq!(
        observations(&delivered_v3),
        vec![&SimObservation::DiscoveryAdvertisementOutcome(
            RouteUpdateOutcome::Accepted
        )]
    );
    let recovered = resolve_and_call(&mut sim, host_b_v3.node(), NonZeroU64::MIN, 15, &peers_v3);
    assert_eq!(
        observations(&recovered),
        vec![&SimObservation::CallAttempt(CallDecision::Sent {
            resolved_node: host_b_v3.node().clone(),
            resolved_runtime: host_b_v3.session().clone(),
        })]
    );
}
