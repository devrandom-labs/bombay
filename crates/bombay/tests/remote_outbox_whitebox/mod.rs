//! Layer 3 live-`Mesh` whitebox tests for `ZenohOutboxTransport`, `Mesh::admit_outbox`,
//! discovery/gateway live updates, and cancel-safe shutdown lifecycle (`#868`).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox tests assert exact outcomes and setup preconditions directly"
)]

use core::fmt;
use core::future::{Future, ready};
use core::num::{NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Notify;
use tokio::time::timeout;
use zenoh::qos::CongestionControl;
use zenoh::query::{ConsolidationMode, QueryTarget};

#[path = "../network_support/mod.rs"]
#[allow(
    clippy::duplicate_mod,
    reason = "every compile root mounts the same shared TLS fixture"
)]
mod network_support;

use network_support::certificates::{Holder, deployment_roots, endpoints};
use network_support::network::reserve_localhost_addresses;

use super::super::discovery;
use super::super::envelope::{self, decode_gateway_discovery_bundle};
use super::super::forwarding::{ForwardingConfig, gateway_discover_key};
use super::super::mesh::{InboundRefusal, Mesh, MeshIdentity, MeshStartupError};
use super::super::network::Network;
use super::super::peer_discovery::DiscoveryPublication;
use super::wire::{
    WireDeliveryToken, WireOutboxRequest, WireOutboxRequestKind, WirePublicationAck,
    WireStreamScope,
};
use super::{
    InboundOutboxDelivery, OUTBOX_WIRE_SCHEMA_VERSION, OutboxAdmission, OutboxDeliveryOutcome,
    OutboxPeerResolver, OutboxResponder, ResolvedOutboxPeer, ZenohOutboxError,
    ZenohOutboxTransport, outbox_protocol_name,
};
use crate::ports::identity::{
    ActorHost, ActorName, AdvertisedProtocol, AdvertisementError, AdvertisementLimits,
    AdvertisementRoute, AdvertisementVersion, AuthorizationDenial, CallerSession, DeploymentId,
    DeploymentMode, EvidenceClaims, ForwardingProvenance, ForwardingSupport, IdentityAssurance,
    NodeAid, Operation, OperationName, OperationPermission, PrincipalAid, ProofSubject,
    ProtectionInput, ProtocolName, RequestBinding, RequestScope, RuntimeSessionId, ScopedActorId,
    TenantId, VerificationFailure, VerificationInput,
};
use crate::ports::outbox::{
    ActionableOutbox, CommandGeneration, CommandId, ExternalEffectContract, HostingEpoch,
    OutboxClaimWrite, OutboxCommit, OutboxItemFailure, OutboxPort, OutboxProgress,
    OutboxProgressWrite, OutboxQuarantine, OutboxRecord, OutboxRelay, OutboxRelayConfig,
    OutboxRetryPolicy, OutboxSnapshot, OutboxTime, OwnedDeliveryToken, OwnedOutboxHead,
    OwnedOutboxIntent, OwnedOutboxRoute, OwnedOutboxStamp, OwnedStreamScope, PriorPublication,
    PublicationAck, TerminalPoisonDisposition,
};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

const SENDER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const TARGET: &str = "EGhvc3QAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const GATEWAY: &str = "EGdhdGV3YXkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const PEER_B: &str = "EG5vYm9keQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SECRET: u64 = 0x8680;
const BOUND: Duration = Duration::from_secs(20);
const SHORT_TIMEOUT: Duration = Duration::from_millis(400);

fn aid(qb64: &str) -> NodeAid {
    qb64.parse().unwrap()
}

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("outbox-wb")).unwrap()
}

fn epoch(value: u64) -> HostingEpoch {
    HostingEpoch::new(NonZeroU64::new(value).unwrap())
}

fn origin_scope() -> OwnedStreamScope {
    OwnedStreamScope::new("outbox-wb", "orders", b"ord-1".as_slice())
}

fn recipient_scope(dep: &str, family: &str) -> OwnedStreamScope {
    OwnedStreamScope::new(dep, family, b"acct-1".as_slice())
}

fn delivery_token(disc: u128) -> OwnedDeliveryToken {
    OwnedDeliveryToken::new(
        origin_scope(),
        CommandId::new(
            CommandGeneration::new(NonZeroU64::MIN),
            NonZeroU128::new(disc).unwrap(),
        ),
        0,
    )
}

#[derive(Clone, Debug)]
struct FakeStoreError;

impl fmt::Display for FakeStoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("fake outbox store error")
    }
}

impl std::error::Error for FakeStoreError {}

struct FakeOutboxState {
    authority: Option<HostingEpoch>,
    records: BTreeMap<OwnedDeliveryToken, OutboxRecord>,
}

/// Deterministic stateful `OutboxPort` fake preserving `OutboxDispatch`'s claim typestate.
struct FakeOutboxStore {
    state: Mutex<FakeOutboxState>,
}

impl FakeOutboxStore {
    fn new(authority: HostingEpoch) -> Self {
        Self {
            state: Mutex::new(FakeOutboxState {
                authority: Some(authority),
                records: BTreeMap::new(),
            }),
        }
    }

    fn insert_ready(&self, intent: OwnedOutboxIntent, initial_epoch: HostingEpoch) {
        let token = intent.token().clone();
        let record = OutboxRecord::new(
            intent,
            OwnedOutboxHead::ready(token.clone(), initial_epoch),
            0,
        )
        .unwrap();
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .records
            .insert(token, record);
    }

    fn insert_record(&self, record: OutboxRecord) {
        let token = record.intent().token().clone();
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .records
            .insert(token, record);
    }

    fn record(&self, token: &OwnedDeliveryToken) -> OutboxRecord {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .records
            .get(token)
            .cloned()
            .unwrap()
    }
}

impl OutboxPort for FakeOutboxStore {
    type Error = FakeStoreError;

    fn load_actionable(
        &self,
        origin: &OwnedStreamScope,
        now: OutboxTime,
        after: Option<&OwnedDeliveryToken>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<ActionableOutbox, Self::Error>> + Send {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut items = Vec::new();
        for (token, record) in &guard.records {
            if token.origin_scope() != origin {
                continue;
            }
            if let Some(cursor) = after
                && token <= cursor
            {
                continue;
            }
            let actionable = match record.head().progress() {
                OutboxProgress::Ready
                | OutboxProgress::Publishing(_)
                | OutboxProgress::Reconciling => true,
                OutboxProgress::RetryAt { due, .. } => due.unix_millis() <= now.unix_millis(),
                OutboxProgress::Published(_)
                | OutboxProgress::Quarantined(_)
                | OutboxProgress::DeadLettered => false,
            };
            if actionable {
                items.push(record.clone());
                if items.len() == limit.get() {
                    break;
                }
            }
        }
        ready(Ok(ActionableOutbox::new(guard.authority, items, None)))
    }

    fn load_record(
        &self,
        token: &OwnedDeliveryToken,
    ) -> impl Future<Output = Result<OutboxSnapshot, Self::Error>> + Send {
        let guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        ready(Ok(OutboxSnapshot::new(
            guard.authority,
            guard.records.get(token).cloned(),
        )))
    }

    fn commit_claim(
        &self,
        write: &OutboxClaimWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(existing) = guard.records.get(write.token()).cloned() else {
            return ready(Ok(OutboxCommit::Refused(
                crate::ports::outbox::OutboxRefusal::WrongIntent,
            )));
        };
        if let Err(refusal) = write.check(
            existing.intent().token().origin_scope(),
            guard.authority,
            existing.head(),
        ) {
            return ready(Ok(OutboxCommit::Refused(refusal)));
        }
        let updated = OutboxRecord::new(
            existing.intent().clone(),
            write.next_head(),
            write.next_attempts(),
        )
        .unwrap();
        guard.records.insert(write.token().clone(), updated);
        ready(Ok(OutboxCommit::Applied))
    }

    fn commit_progress(
        &self,
        write: &OutboxProgressWrite,
    ) -> impl Future<Output = Result<OutboxCommit, Self::Error>> + Send {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(existing) = guard.records.get(write.token()).cloned() else {
            return ready(Ok(OutboxCommit::Refused(
                crate::ports::outbox::OutboxRefusal::WrongIntent,
            )));
        };
        if let Err(refusal) = write.check(
            existing.intent().token().origin_scope(),
            guard.authority,
            existing.head(),
        ) {
            return ready(Ok(OutboxCommit::Refused(refusal)));
        }
        let updated = OutboxRecord::new(
            existing.intent().clone(),
            write.next_head(),
            write.attempts(),
        )
        .unwrap();
        guard.records.insert(write.token().clone(), updated);
        ready(Ok(OutboxCommit::Applied))
    }
}

#[derive(Clone, Debug)]
struct FakeResolverError(&'static str);

impl fmt::Display for FakeResolverError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for FakeResolverError {}

#[derive(Clone)]
struct StaticResolver {
    target: Result<NodeAid, &'static str>,
}

impl OutboxPeerResolver for StaticResolver {
    type Error = FakeResolverError;

    fn resolve(
        &self,
        _recipient: &OwnedStreamScope,
    ) -> impl Future<Output = Result<ResolvedOutboxPeer, Self::Error>> + Send {
        let outcome = match &self.target {
            Ok(node) => Ok(ResolvedOutboxPeer::new(node.clone())),
            Err(message) => Err(FakeResolverError(message)),
        };
        ready(outcome)
    }
}

/// Configurable identity wrapper for testing `Assurance` downgrade, `Protection` failure,
/// and dynamic `authorize_inbound` denial without consuming a replay slot.
struct ConfigurableIdentity {
    inner: SimulatedMeshIdentity,
    downgrade_assurance: Arc<AtomicBool>,
    fail_protect: Arc<AtomicBool>,
    deny_inbound: Arc<AtomicBool>,
}

impl ConfigurableIdentity {
    fn new(inner: SimulatedMeshIdentity) -> Self {
        Self {
            inner,
            downgrade_assurance: Arc::new(AtomicBool::new(false)),
            fail_protect: Arc::new(AtomicBool::new(false)),
            deny_inbound: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl MeshIdentity for ConfigurableIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn deployment(&self) -> &DeploymentId {
        self.inner.deployment()
    }

    fn tenant(&self) -> &TenantId {
        self.inner.tenant()
    }

    fn network(&self) -> &Network {
        self.inner.network()
    }

    fn assurance(&self) -> IdentityAssurance {
        if self.downgrade_assurance.load(Ordering::Acquire) {
            IdentityAssurance::Cryptographic
        } else {
            self.inner.assurance()
        }
    }

    fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> impl Future<Output = Result<Box<[u8]>, Self::Error>> + Send + 'a {
        let fail = self.fail_protect.load(Ordering::Acquire);
        async move {
            if fail {
                return Err(SimulatedProofError::Mismatch);
            }
            self.inner.protect(input).await
        }
    }

    fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> impl Future<Output = Result<Arc<EvidenceClaims>, VerificationFailure<Self::Error>>> + Send + 'a
    {
        self.inner.verify(input)
    }

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        _request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if self.deny_inbound.load(Ordering::Acquire) {
            Err(AuthorizationDenial::Forbidden)
        } else {
            Ok(())
        }
    }
}

struct FixedOutcomeResponder {
    outcome: OutboxDeliveryOutcome,
    calls: Arc<AtomicUsize>,
    gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl OutboxResponder for FixedOutcomeResponder {
    async fn deliver(&self, _delivery: InboundOutboxDelivery) -> OutboxDeliveryOutcome {
        self.calls.fetch_add(1, Ordering::AcqRel);
        if let Some((entered, release)) = &self.gate {
            entered.notify_one();
            release.notified().await;
        }
        self.outcome
    }
}

fn peer_pair() -> (Network, Network) {
    let [addr] = reserve_localhost_addresses::<1>();
    let target = Network::peer(
        Some(endpoints(&Holder::Recipient, vec![addr.clone()])),
        None,
        deployment_roots(),
    );
    let sender = Network::peer(
        None,
        Some(endpoints(&Holder::Caller, vec![addr])),
        deployment_roots(),
    );
    (target, sender)
}

fn valid_outbox_binding(
    target: &Mesh<ConfigurableIdentity>,
    family: &str,
    sequence: u64,
) -> RequestBinding {
    let protocol = outbox_protocol_name(family).unwrap();
    RequestBinding {
        caller: CallerSession {
            principal: aid(SENDER).into(),
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).unwrap(),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: target.identity().tenant().clone(),
            actor: ScopedActorId {
                controller: PrincipalAid::from(target.identity().node_aid().clone()),
                name: ActorName::try_from(Box::from(protocol.as_str())).unwrap(),
            },
            protocol,
            operation: Operation {
                name: OperationName::try_from(Box::from("deliver")).unwrap(),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node: target.identity().node_aid().clone(),
            runtime: target.runtime_ref().clone(),
            generation: 0,
        },
        sequence,
        grant_issuer: aid(SENDER).into(),
        authority_revision: 0,
        forwarding: None,
    }
}

fn wire_request_for(dep: &str, family: &str) -> WireOutboxRequest {
    WireOutboxRequest {
        version: 1,
        kind: WireOutboxRequestKind::DeliverV1,
        token: WireDeliveryToken {
            origin: WireStreamScope {
                deployment: "outbox-wb".into(),
                family: "orders".into(),
                entity_id: b"ord-1".to_vec(),
            },
            generation: 1,
            discriminator: "99".into(),
            ordinal: 0,
        },
        attempt_epoch: 1,
        attempt_revision: 1,
        recipient: WireStreamScope {
            deployment: dep.into(),
            family: family.into(),
            entity_id: b"acct-1".to_vec(),
        },
        acknowledgement: WirePublicationAck::RecipientCommitted,
        payload: b"hello".to_vec(),
    }
}

async fn sign_request(
    signer: &SimulatedMeshIdentity,
    binding: &RequestBinding,
    wire: &WireOutboxRequest,
) -> (Vec<u8>, Box<[u8]>) {
    let protected = envelope::encode_request(binding, wire).unwrap();
    let proof = signer
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::Request(binding),
        })
        .await
        .unwrap();
    (protected, proof)
}

fn durable_intent(disc: u128, dep: &str, family: &str, payload: Vec<u8>) -> OwnedOutboxIntent {
    OwnedOutboxIntent::new(
        delivery_token(disc),
        OwnedOutboxRoute::Durable {
            recipient: recipient_scope(dep, family),
            acknowledgement: PublicationAck::RecipientCommitted,
        },
        payload,
    )
}

async fn verify_presend_refusals(
    store: &Arc<FakeOutboxStore>,
    transport: &Arc<ZenohOutboxTransport<ConfigurableIdentity, StaticResolver>>,
    config: OutboxRelayConfig,
    ep: HostingEpoch,
) {
    let tokens = [
        delivery_token(1),
        delivery_token(2),
        delivery_token(3),
        delivery_token(4),
        delivery_token(5),
    ];
    store.insert_ready(
        OwnedOutboxIntent::new(
            tokens[0].clone(),
            OwnedOutboxRoute::External {
                destination: Arc::from(b"https://example.invalid".as_slice()),
                contract: ExternalEffectContract::Idempotent,
            },
            b"ok".as_slice(),
        ),
        ep,
    );
    store.insert_ready(durable_intent(2, "other-dep", "ledger", b"ok".to_vec()), ep);
    store.insert_ready(
        durable_intent(3, "outbox-wb", "bad/family", b"ok".to_vec()),
        ep,
    );
    store.insert_ready(
        durable_intent(4, "outbox-wb", "ledger", vec![b'x'; 16_384]),
        ep,
    );
    store.insert_ready(durable_intent(5, "outbox-wb", "ledger", b"ok".to_vec()), ep);

    let r1 = OutboxRelay::new(Arc::clone(store), Arc::clone(transport), config)
        .drain_origin(&origin_scope(), ep, OutboxTime::from_unix_millis(100))
        .await
        .unwrap();
    assert_eq!(r1.retried, 5);
    assert!(r1.failures.is_empty());
    for token in &tokens {
        assert!(matches!(
            store.record(token).head().progress(),
            OutboxProgress::RetryAt {
                prior: PriorPublication::NoUnresolvedAttempt,
                ..
            }
        ));
    }
}

async fn warmup_target_route(
    transport: &Arc<ZenohOutboxTransport<ConfigurableIdentity, StaticResolver>>,
    config: OutboxRelayConfig,
    ep: HostingEpoch,
) {
    let warmup_store = Arc::new(FakeOutboxStore::new(ep));
    warmup_store.insert_ready(
        durable_intent(100, "outbox-wb", "ledger", b"warmup".to_vec()),
        ep,
    );
    let warmup_relay = OutboxRelay::new(warmup_store, Arc::clone(transport), config);
    for attempt in 0..20 {
        let report = warmup_relay
            .drain_origin(
                &origin_scope(),
                ep,
                OutboxTime::from_unix_millis(100 + attempt * 100),
            )
            .await
            .unwrap();
        if report.published == 1 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("target outbox route must become reachable over mTLS");
}

async fn verify_incompatible_and_conserved_errors(
    sender_mesh: &Arc<Mesh<ConfigurableIdentity>>,
    fail_protect: &Arc<AtomicBool>,
    store: &Arc<FakeOutboxStore>,
    transport: &Arc<ZenohOutboxTransport<ConfigurableIdentity, StaticResolver>>,
    config: OutboxRelayConfig,
    ep: HostingEpoch,
) {
    let t_unresolved = delivery_token(6);
    store.insert_record(
        OutboxRecord::new(
            durable_intent(6, "outbox-wb", "ledger", b"prior-sent".to_vec()),
            OwnedOutboxHead::new(
                OwnedOutboxStamp::new(t_unresolved.clone(), ep, 2),
                OutboxProgress::RetryAt {
                    due: OutboxTime::from_unix_millis(50),
                    prior: PriorPublication::Unresolved,
                },
            ),
            1,
        )
        .unwrap(),
    );
    let incompat_transport = Arc::new(
        ZenohOutboxTransport::new(
            Arc::clone(sender_mesh),
            StaticResolver {
                target: Ok(aid(TARGET)),
            },
        )
        .with_timeout(SHORT_TIMEOUT)
        .unwrap()
        .with_schema_version(NonZeroU64::new(99).unwrap()),
    );
    let _r2 = OutboxRelay::new(Arc::clone(store), incompat_transport, config)
        .drain_origin(&origin_scope(), ep, OutboxTime::from_unix_millis(100))
        .await
        .unwrap();
    assert_eq!(
        store.record(&t_unresolved).head().progress(),
        OutboxProgress::Quarantined(OutboxQuarantine::Poison(PriorPublication::Unresolved))
    );

    let t_resolver = delivery_token(7);
    let resolver_store = Arc::new(FakeOutboxStore::new(ep));
    resolver_store.insert_ready(durable_intent(7, "outbox-wb", "ledger", b"ok".to_vec()), ep);
    let failing_resolver = Arc::new(
        ZenohOutboxTransport::new(
            Arc::clone(sender_mesh),
            StaticResolver {
                target: Err("directory temporarily unavailable"),
            },
        )
        .with_timeout(SHORT_TIMEOUT)
        .unwrap(),
    );
    let r_res = OutboxRelay::new(resolver_store, failing_resolver, config)
        .drain_origin(&origin_scope(), ep, OutboxTime::from_unix_millis(100))
        .await
        .unwrap();
    assert_eq!(r_res.retried, 1);
    assert!(matches!(
        r_res.failures.as_slice(),
        [OutboxItemFailure::Transport {
            token,
            cause: ZenohOutboxError::Resolver(FakeResolverError(
                "directory temporarily unavailable"
            )),
        }] if token == &t_resolver
    ));

    let t_protect = delivery_token(8);
    let protect_store = Arc::new(FakeOutboxStore::new(ep));
    protect_store.insert_ready(durable_intent(8, "outbox-wb", "ledger", b"ok".to_vec()), ep);
    fail_protect.store(true, Ordering::Release);
    let r_prot = OutboxRelay::new(protect_store, Arc::clone(transport), config)
        .drain_origin(&origin_scope(), ep, OutboxTime::from_unix_millis(100))
        .await
        .unwrap();
    fail_protect.store(false, Ordering::Release);
    assert_eq!(r_prot.retried, 1);
    assert!(matches!(
        r_prot.failures.as_slice(),
        [OutboxItemFailure::Transport {
            token,
            cause: ZenohOutboxError::Protection(SimulatedProofError::Mismatch),
        }] if token == &t_protect
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zenoh_outbox_transport_law2_refusals_and_conserved_errors_via_relay() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target_mesh = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(aid(TARGET), deployment(), target_net, SECRET),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let sender_cfg = ConfigurableIdentity::new(SimulatedMeshIdentity::new(
            aid(SENDER),
            deployment(),
            sender_net,
            SECRET,
        ));
        let fail_protect = Arc::clone(&sender_cfg.fail_protect);
        let sender_mesh = Arc::new(
            Mesh::open(sender_cfg, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );
        let ep = epoch(1);
        let store = Arc::new(FakeOutboxStore::new(ep));
        let retry = OutboxRetryPolicy::new(
            NonZeroU32::new(2).unwrap(),
            Duration::from_millis(10),
            Duration::from_millis(50),
            TerminalPoisonDisposition::DeadLetter,
        )
        .unwrap();
        let config = OutboxRelayConfig::standard().with_retry(retry);
        let transport = Arc::new(
            ZenohOutboxTransport::new(
                Arc::clone(&sender_mesh),
                StaticResolver {
                    target: Ok(aid(TARGET)),
                },
            )
            .with_timeout(SHORT_TIMEOUT)
            .unwrap(),
        );

        verify_presend_refusals(&store, &transport, config, ep).await;
        let _exposure = target_mesh
            .expose_outbox(
                "ledger",
                FixedOutcomeResponder {
                    outcome: OutboxDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .unwrap();
        warmup_target_route(&transport, config, ep).await;
        verify_incompatible_and_conserved_errors(
            &sender_mesh,
            &fail_protect,
            &store,
            &transport,
            config,
            ep,
        )
        .await;

        sender_mesh.close().await.unwrap();
        target_mesh.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn verify_misrouted_matrix(
    target: &Mesh<ConfigurableIdentity>,
    signer: &SimulatedMeshIdentity,
    protocol: &ProtocolName,
    wire: &WireOutboxRequest,
) {
    let mut bad_actor = valid_outbox_binding(target, "ledger", 20);
    bad_actor.scope.actor.name = ActorName::try_from(Box::from("other")).unwrap();
    let mut bad_op = valid_outbox_binding(target, "ledger", 21);
    bad_op.scope.operation.name = OperationName::try_from(Box::from("credit")).unwrap();
    let mut bad_perm = valid_outbox_binding(target, "ledger", 22);
    bad_perm.scope.operation.permission = OperationPermission::Stop;
    let mut bad_fwd = valid_outbox_binding(target, "ledger", 23);
    bad_fwd.forwarding = Some(ForwardingProvenance::single_hop(
        aid(GATEWAY),
        RuntimeSessionId::try_from(Box::from("gw-rt")).unwrap(),
    ));
    let mut bad_ctrl = valid_outbox_binding(target, "ledger", 24);
    bad_ctrl.scope.actor.controller = PrincipalAid::from(aid(PEER_B));
    let mut bad_tenant = valid_outbox_binding(target, "ledger", 25);
    bad_tenant.scope.tenant = TenantId::try_from(Box::from("other-tenant")).unwrap();

    for binding in [bad_actor, bad_op, bad_perm, bad_fwd, bad_ctrl, bad_tenant] {
        let (protected, proof) = sign_request(signer, &binding, wire).await;
        assert!(matches!(
            target
                .admit_outbox(&protected, &proof, protocol, "ledger")
                .await,
            Err(InboundRefusal::Misrouted)
        ));
    }

    let seq26 = valid_outbox_binding(target, "ledger", 26);
    for smuggled in [
        wire_request_for("outbox-wb", "billing"),
        wire_request_for("other-dep", "ledger"),
    ] {
        let (protected, proof) = sign_request(signer, &seq26, &smuggled).await;
        assert!(matches!(
            target
                .admit_outbox(&protected, &proof, protocol, "ledger")
                .await,
            Err(InboundRefusal::Misrouted)
        ));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admit_outbox_enforces_full_security_matrix_and_shared_replay_window() {
    timeout(BOUND, async {
        let (target_net, sender_net) = peer_pair();
        let target_id = ConfigurableIdentity::new(SimulatedMeshIdentity::new(
            aid(TARGET),
            deployment(),
            target_net,
            SECRET,
        ));
        let downgrade = Arc::clone(&target_id.downgrade_assurance);
        let deny = Arc::clone(&target_id.deny_inbound);
        let target = Arc::new(
            Mesh::open(target_id, DeploymentMode::ExplicitTest)
                .await
                .unwrap(),
        );
        let signer = SimulatedMeshIdentity::new(aid(SENDER), deployment(), sender_net, SECRET);
        let protocol = outbox_protocol_name("ledger").unwrap();

        let valid = valid_outbox_binding(&target, "ledger", 10);
        let wire = wire_request_for("outbox-wb", "ledger");
        let (protected, proof) = sign_request(&signer, &valid, &wire).await;
        assert!(matches!(
            target
                .admit_outbox(&protected, &proof, &protocol, "ledger")
                .await
                .unwrap(),
            OutboxAdmission::Deliver { .. }
        ));
        assert!(matches!(
            target
                .admit_outbox(&protected, &proof, &protocol, "ledger")
                .await,
            Err(InboundRefusal::Replay(_))
        ));

        let rpc_protocol = ProtocolName::try_from(Box::from("Counter")).unwrap();
        let mut rpc_binding = valid.clone();
        rpc_binding.scope.protocol = rpc_protocol.clone();
        rpc_binding.scope.actor.name = ActorName::try_from(Box::from("Counter")).unwrap();
        rpc_binding.scope.operation.name = OperationName::try_from(Box::from("value")).unwrap();
        let rpc_protected = envelope::encode_request(&rpc_binding, &()).unwrap();
        let rpc_proof = signer
            .protect(ProtectionInput {
                protected: &rpc_protected,
                subject: ProofSubject::Request(&rpc_binding),
            })
            .await
            .unwrap();
        assert!(matches!(
            target
                .admit(&rpc_protected, &rpc_proof, &rpc_protocol, |_| Some(
                    OperationPermission::Send
                ))
                .await,
            Err(InboundRefusal::Replay(_))
        ));

        deny.store(true, Ordering::Release);
        let seq11 = valid_outbox_binding(&target, "ledger", 11);
        let (protected_11, proof_11) = sign_request(&signer, &seq11, &wire).await;
        assert!(matches!(
            target
                .admit_outbox(&protected_11, &proof_11, &protocol, "ledger")
                .await
                .unwrap(),
            OutboxAdmission::Denied {
                denial: AuthorizationDenial::Forbidden,
                ..
            }
        ));
        deny.store(false, Ordering::Release);
        assert!(matches!(
            target
                .admit_outbox(&protected_11, &proof_11, &protocol, "ledger")
                .await
                .unwrap(),
            OutboxAdmission::Deliver { .. }
        ));

        verify_misrouted_matrix(&target, &signer, &protocol, &wire).await;

        downgrade.store(true, Ordering::Release);
        let seq27 = valid_outbox_binding(&target, "ledger", 27);
        let (protected_27, proof_27) = sign_request(&signer, &seq27, &wire).await;
        assert!(matches!(
            target
                .admit_outbox(&protected_27, &proof_27, &protocol, "ledger")
                .await,
            Err(InboundRefusal::Assurance)
        ));
        downgrade.store(false, Ordering::Release);
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn pull_gateway_advertisement_summary(
    caller: &Mesh<SimulatedMeshIdentity>,
) -> (Vec<String>, ForwardingSupport, u64) {
    let discover_key = gateway_discover_key(&deployment(), &aid(GATEWAY)).unwrap();
    let replies = caller
        .session
        .native()
        .get(discover_key.as_str())
        .payload(aid(TARGET).to_qb64().into_bytes())
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .congestion_control(CongestionControl::Drop)
        .timeout(Duration::from_secs(3))
        .await
        .unwrap();
    let reply = replies.recv_async().await.unwrap();
    let sample = reply.result().unwrap();
    let raw = sample.payload().to_bytes();
    let bundle = decode_gateway_discovery_bundle(&raw).unwrap();
    let msg = discovery::decode_discovery_message(
        bundle.gateway_protected,
        AdvertisementLimits::standard(),
    )
    .unwrap();
    let discovery::DiscoveryMessage::Advertisement(adv) = msg else {
        panic!("expected gateway NodeAdvertisement");
    };
    let AdvertisementRoute::Direct(direct) = adv.route() else {
        panic!("expected Direct route");
    };
    let names = direct
        .protocols()
        .iter()
        .map(|p| p.protocol.as_str().to_owned())
        .collect();
    (names, direct.forwarding(), adv.version().sequence)
}

async fn verify_target_drop_sequence_and_close_races(
    target: &Arc<Mesh<SimulatedMeshIdentity>>,
    counter_proto: AdvertisedProtocol,
) {
    let dropped_exposure = target
        .expose_outbox(
            "ledger",
            FixedOutcomeResponder {
                outcome: OutboxDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .unwrap();
    drop(dropped_exposure);
    let re_exposed = target
        .expose_outbox(
            "ledger",
            FixedOutcomeResponder {
                outcome: OutboxDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .unwrap();

    let near_max = target
        .prepare_advertisement_with_version(
            vec![
                counter_proto,
                AdvertisedProtocol {
                    protocol: outbox_protocol_name("ledger").unwrap(),
                    schema_version: OUTBOX_WIRE_SCHEMA_VERSION,
                },
            ],
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: target.identity().discovery_epoch(),
                sequence: u64::MAX - 1,
            },
        )
        .await
        .unwrap();
    target.publish_discovery(near_max).await.unwrap();
    let seq_reserved_err = target
        .expose_outbox(
            "billing",
            FixedOutcomeResponder {
                outcome: OutboxDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        )
        .await
        .expect_err("sequence u64::MAX must remain reserved for terminal withdrawal");
    assert!(matches!(seq_reserved_err, MeshStartupError::Declaration(_)));

    drop(re_exposed);
    let t_expose = Arc::clone(target);
    let t_withdraw = Arc::clone(target);
    let (expose_res, withdraw_res) = tokio::join!(
        t_expose.expose_outbox(
            "concurrent",
            FixedOutcomeResponder {
                outcome: OutboxDeliveryOutcome::Committed,
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            },
        ),
        t_withdraw.withdraw_discovery(),
    );
    withdraw_res.unwrap();
    drop(expose_res);
    assert!(matches!(
        *target
            .discovery
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
        DiscoveryPublication::Withdrawn
    ));
}

struct GatewayTopology {
    target: Arc<Mesh<SimulatedMeshIdentity>>,
    gateway: Arc<Mesh<SimulatedMeshIdentity>>,
    caller: Arc<Mesh<SimulatedMeshIdentity>>,
}

async fn open_gateway_topology() -> GatewayTopology {
    let [gw_addr, target_addr] = reserve_localhost_addresses::<2>();
    let target = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(TARGET),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Recipient, vec![target_addr.clone()])),
                    None,
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let gateway = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(GATEWAY),
                deployment(),
                Network::peer(
                    Some(endpoints(&Holder::Router, vec![gw_addr.clone()])),
                    Some(endpoints(&Holder::Caller, vec![target_addr])),
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let caller = Arc::new(
        Mesh::open(
            SimulatedMeshIdentity::new(
                aid(SENDER),
                deployment(),
                Network::peer(
                    None,
                    Some(endpoints(&Holder::Caller, vec![gw_addr])),
                    deployment_roots(),
                ),
                SECRET,
            ),
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    GatewayTopology {
        target,
        gateway,
        caller,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbox_discovery_gateway_drop_and_shutdown_lifecycle_invariants() {
    timeout(BOUND, async {
        let GatewayTopology {
            target,
            gateway,
            caller,
        } = open_gateway_topology().await;

        let counter_proto = AdvertisedProtocol {
            protocol: ProtocolName::try_from(Box::from("Counter")).unwrap(),
            schema_version: NonZeroU64::MIN,
        };
        let target_prep = target
            .prepare_advertisement(vec![counter_proto.clone()], ForwardingSupport::Disabled)
            .await
            .unwrap();
        target.publish_discovery(target_prep).await.unwrap();
        let gw_prep = gateway
            .prepare_advertisement(vec![counter_proto.clone()], ForwardingSupport::Enabled)
            .await
            .unwrap();
        gateway.publish_discovery(gw_prep).await.unwrap();
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();

        let gw_outbox = gateway
            .expose_outbox(
                "orders",
                FixedOutcomeResponder {
                    outcome: OutboxDeliveryOutcome::Committed,
                    calls: Arc::new(AtomicUsize::new(0)),
                    gate: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            gateway
                .expose_outbox(
                    "orders",
                    FixedOutcomeResponder {
                        outcome: OutboxDeliveryOutcome::Committed,
                        calls: Arc::new(AtomicUsize::new(0)),
                        gate: None,
                    },
                )
                .await,
            Err(MeshStartupError::Advertisement(
                AdvertisementError::DuplicateProtocol
            ))
        ));

        let (names_exposed, fwd_exposed, seq_exposed) =
            pull_gateway_advertisement_summary(&caller).await;
        assert!(names_exposed.contains(&"Counter".to_owned()));
        assert!(names_exposed.contains(&"outbox/orders".to_owned()));
        assert_eq!(fwd_exposed, ForwardingSupport::Enabled);
        assert_eq!(seq_exposed, 1);

        gw_outbox.withdraw().await.unwrap();
        let (names_after, fwd_after, seq_after) = pull_gateway_advertisement_summary(&caller).await;
        assert_eq!(names_after, vec!["Counter".to_owned()]);
        assert_eq!(fwd_after, ForwardingSupport::Enabled);
        assert_eq!(seq_after, 2);

        verify_target_drop_sequence_and_close_races(&target, counter_proto).await;

        for exposure in gw_exposures {
            exposure.withdraw().await.unwrap();
        }
        let target_weak = Arc::downgrade(&target);
        caller.close().await.unwrap();
        gateway.close().await.unwrap();
        target.close().await.unwrap();
        drop(target);
        assert!(
            target_weak.upgrade().is_none(),
            "dropped OutboxExposure and closed Mesh must not retain any Arc<Mesh> cycle"
        );
    })
    .await
    .unwrap();
}
