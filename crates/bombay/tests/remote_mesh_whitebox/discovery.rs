//! Layer 3 live mTLS Zenoh authenticated discovery witnesses (`DISC-02, 03, 05..08`).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox discovery tests assert setup and acquired live outcomes"
)]

use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;
use tokio::time::{sleep, timeout};
use zenoh::qos::CongestionControl;

use super::super::super::forwarding::{ForwardingConfig, gateway_discover_key};
use super::super::super::peer_discovery::{
    DiscoveryPublication, GatewayBundleAdmission, PeerSubscriptions, SignedDiscovery,
    discovery_push_key, encode_gateway_discovery_bundle,
};
use super::super::{
    DeploymentMode, Mesh, MeshIdentity, RemoteCallError, RemoteCaller, RemoteRefusal,
    RemoteUncertainty, actor_key, discovery, node_key,
};
use super::network_support::certificates::{Holder, deployment_roots, endpoints};
use super::{
    BOUND, CALLER, Counting, Double, GATEWAY, Meshes, NODE, OTHER, OTHER_GATEWAY, PROTOCOL,
    await_route_ready, bound_locator, connecting_to, deployment, direct_advertisement, listening,
    open, protocol, publish_counter_discovery, runtime, sign_advertisement_for,
};
use crate::ports::identity::{
    AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits, AdvertisementRouteInput,
    AdvertisementVersion, AdvertisementWithdrawal, AuthorityTime, AuthorizationRefusal,
    CompatibilityRefusal, CompatibilityRequirement, DeploymentId, DiscoveryEpoch, EvidenceClaims,
    ForwardingSupport, IdentityAssurance, NodeAdvertisement, NodeAdvertisementInput, NodeAid,
    PrincipalAid, ProofSubject, ProtectionInput, ProtocolName, RouteCacheConfig,
    RouteUpdateOutcome, RuntimeSessionId, TenantId, VerificationFailure, VerificationInput,
};
use crate::remote::{Network, request_binding};
use crate::remote_adapter::envelope;
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};

const SHORT_TIMEOUT: Duration = Duration::from_millis(600);
const POLL_STEP: Duration = Duration::from_millis(15);

const VOLATILE_V0: AdvertisementVersion = AdvertisementVersion {
    epoch: DiscoveryEpoch::Volatile,
    sequence: 0,
};

async fn sign_custom_advertisement(
    signer_aid: &NodeAid,
    adv: &NodeAdvertisement,
) -> SignedDiscovery {
    let signer = SimulatedMeshIdentity::new(signer_aid.clone(), deployment(), listening(), 7);
    let protected = discovery::encode_advertisement(adv).unwrap();
    let proof = signer
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::NodeAdvertisement(adv),
        })
        .await
        .unwrap();
    SignedDiscovery {
        protected: Arc::from(protected),
        proof: Arc::from(proof),
    }
}

fn redirect_advertisement(
    from: &NodeAid,
    to: &NodeAid,
    runtime_id: &RuntimeSessionId,
    version: AdvertisementVersion,
) -> NodeAdvertisement {
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment(),
            tenant: TenantId::default(),
            node: from.clone(),
            runtime: runtime_id.clone(),
            version,
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: AdvertisementRouteInput::Redirect { target: to.clone() },
            ttl_millis: NonZeroU64::new(30_000).unwrap(),
            expires_at: AuthorityTime(u64::MAX),
        },
        AdvertisementLimits::standard(),
    )
    .unwrap()
}

pub(super) async fn sign_redirect_advertisement(
    from: &NodeAid,
    to: &NodeAid,
    runtime_id: &RuntimeSessionId,
    version: AdvertisementVersion,
) -> SignedDiscovery {
    let adv = redirect_advertisement(from, to, runtime_id, version);
    sign_custom_advertisement(from, &adv).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc03_gateway_discovery_preserves_schema_version_mismatch() {
    timeout(BOUND, async {
        let target = open(NODE, listening(), |d| d).await;
        let target_addr = bound_locator(&target).await;
        let _target_signed = publish_counter_discovery(&target, ForwardingSupport::Disabled).await;

        let gateway = open(
            GATEWAY,
            Network::peer(
                Some(endpoints(&Holder::Router, vec!["localhost:0".to_owned()])),
                Some(endpoints(&Holder::Caller, vec![target_addr])),
                deployment_roots(),
            ),
            |d| d,
        )
        .await;
        let gw_addr = bound_locator(&gateway).await;
        let _gw_signed = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();
        let caller = open(CALLER, connecting_to(gw_addr), |d| d).await;

        let disc_key =
            String::from(gateway_discover_key(&deployment(), &GATEWAY.parse().unwrap()).unwrap());
        let tgt_disc_key = String::from(node_key(&deployment(), &NODE.parse().unwrap()).unwrap());
        await_route_ready(gateway.session.native(), &tgt_disc_key).await;
        await_route_ready(caller.session.native(), &disc_key).await;

        let expected_v2 = NonZeroU64::new(2).unwrap();
        let schema_refused =
            RemoteCaller::new(Arc::clone(&caller), NODE.parse().unwrap(), PROTOCOL)
                .with_schema_version(expected_v2)
                .via(GATEWAY.parse().unwrap())
                .with_timeout(SHORT_TIMEOUT)
                .call::<_, u64>("value", ())
                .await;
        assert!(
            matches!(
                schema_refused,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::SchemaVersionMismatch {
                        expected,
                        advertised,
                    }
                ))) if expected == expected_v2 && advertised == NonZeroU64::MIN
            ),
            "gateway discovery must preserve SchemaVersionMismatch: {schema_refused:?}"
        );

        for exposure in gw_exposures.into_iter().rev() {
            exposure.withdraw().await.unwrap();
        }
        caller.close().await.unwrap();
        gateway.close().await.unwrap();
        target.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc03_gateway_disabled_forwarding_refuses_pre_send() {
    timeout(BOUND, async {
        let disabled_gw = open(OTHER_GATEWAY, listening(), |d| d).await;
        let disabled_addr = bound_locator(&disabled_gw).await;
        let disabled_gw_aid: NodeAid = OTHER_GATEWAY.parse().unwrap();
        let disabled_disc_key =
            String::from(gateway_discover_key(&deployment(), &disabled_gw_aid).unwrap());
        let disabled_q = disabled_gw
            .session
            .native()
            .declare_queryable(disabled_disc_key.clone())
            .await
            .unwrap();
        let caller = open(CALLER, connecting_to(disabled_addr), |d| d).await;
        await_route_ready(caller.session.native(), &disabled_disc_key).await;

        let gw_disabled_signed = sign_advertisement_for(
            &disabled_gw_aid,
            &disabled_gw.runtime,
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        )
        .await;
        let tgt_signed = sign_advertisement_for(
            &NODE.parse().unwrap(),
            &runtime("tgt-ok"),
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        )
        .await;
        let bundle = encode_gateway_discovery_bundle(&gw_disabled_signed, &tgt_signed).unwrap();
        let responder = tokio::spawn(async move {
            let query = disabled_q.recv_async().await.unwrap();
            query
                .reply(query.key_expr().clone(), bundle)
                .await
                .unwrap();
        });
        let gw_disabled_err =
            RemoteCaller::new(Arc::clone(&caller), NODE.parse().unwrap(), PROTOCOL)
                .via(disabled_gw_aid)
                .with_timeout(SHORT_TIMEOUT)
                .call::<_, u64>("value", ())
                .await;
        assert!(
            matches!(
                gw_disabled_err,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::ForwardingNotAdvertised
                )))
            ),
            "gateway with ForwardingSupport::Disabled must refuse ForwardingNotAdvertised: {gw_disabled_err:?}"
        );
        responder.await.unwrap();
        caller.close().await.unwrap();
        disabled_gw.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[derive(Clone, Debug)]
struct TargetGrant {
    issuer: PrincipalAid,
    revision: u64,
}

struct PerTargetGrantIdentity {
    inner: SimulatedMeshIdentity,
    grants: BTreeMap<NodeAid, TargetGrant>,
}

impl MeshIdentity for PerTargetGrantIdentity {
    type Error = SimulatedProofError;

    fn node_aid(&self) -> &NodeAid {
        self.inner.node_aid()
    }

    fn grant_issuer(&self, target: &NodeAid, protocol: &ProtocolName) -> PrincipalAid {
        self.grants.get(target).map_or_else(
            || self.inner.grant_issuer(target, protocol),
            |g| g.issuer.clone(),
        )
    }

    fn authority_revision(&self, target: &NodeAid, protocol: &ProtocolName) -> u64 {
        self.grants.get(target).map_or_else(
            || self.inner.authority_revision(target, protocol),
            |g| g.revision,
        )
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
        self.inner.assurance()
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        self.inner.verify(input).await
    }

    fn authorize_redirect(&self, from: &NodeAid, to: &NodeAid) -> Result<(), AuthorizationRefusal> {
        self.inner.authorize_redirect(from, to)
    }
}

async fn assert_authorized_redirect_retargets_binding(
    dest_host: super::Node,
    dest_addr: String,
    source_aid: NodeAid,
    dest_aid: NodeAid,
    dest_actor_q: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
) {
    let source_issuer: PrincipalAid = PrincipalAid::from(GATEWAY.parse::<NodeAid>().unwrap());
    let dest_issuer: PrincipalAid = PrincipalAid::from(OTHER_GATEWAY.parse::<NodeAid>().unwrap());
    let dest_revision = 42_u64;
    let identity = PerTargetGrantIdentity {
        inner: SimulatedMeshIdentity::new(
            CALLER.parse().unwrap(),
            deployment(),
            connecting_to(dest_addr),
            7,
        )
        .allow_redirect(source_aid.clone(), dest_aid.clone()),
        grants: BTreeMap::from([
            (
                source_aid.clone(),
                TargetGrant {
                    issuer: source_issuer,
                    revision: 7,
                },
            ),
            (
                dest_aid.clone(),
                TargetGrant {
                    issuer: dest_issuer.clone(),
                    revision: dest_revision,
                },
            ),
        ]),
    };
    let allow_caller = Arc::new(
        Mesh::open(identity, DeploymentMode::ExplicitTest)
            .await
            .unwrap(),
    );
    await_route_ready(
        allow_caller.session.native(),
        &String::from(node_key(&deployment(), &source_aid).unwrap()),
    )
    .await;
    await_route_ready(
        allow_caller.session.native(),
        &String::from(node_key(&deployment(), &dest_aid).unwrap()),
    )
    .await;
    await_route_ready(
        allow_caller.session.native(),
        &String::from(actor_key(&deployment(), &dest_aid, PROTOCOL).unwrap()),
    )
    .await;

    let expected_dest = dest_aid.clone();
    let actor_task = tokio::spawn(async move {
        let query = dest_actor_q.recv_async().await.unwrap();
        let binding = request_binding(&query.payload().unwrap().to_bytes()).unwrap();
        assert_eq!(binding.target.node, expected_dest);
        assert_eq!(
            binding.scope.actor.controller,
            PrincipalAid::from(expected_dest)
        );
        assert_eq!(binding.grant_issuer, dest_issuer);
        assert_eq!(binding.authority_revision, dest_revision);
        let reply_bytes = envelope::encode_reply(&binding, &Value::from(123_u64)).unwrap();
        let sealed = dest_host
            .seal(reply_bytes, ProofSubject::Reply(&binding))
            .await
            .unwrap();
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.into_vec())
            .await
            .unwrap();
    });

    let redirected = RemoteCaller::new(Arc::clone(&allow_caller), source_aid, PROTOCOL)
        .with_timeout(Duration::from_secs(3))
        .call::<_, u64>("value", ())
        .await
        .unwrap();
    assert_eq!(redirected, 123);
    actor_task.await.unwrap();
    allow_caller.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc06_redirect_default_deny_authorized_retarget_loop_and_hop_limit() {
    timeout(BOUND, async {
        let source_aid: NodeAid = NODE.parse().unwrap();
        let dest_aid: NodeAid = OTHER.parse().unwrap();

        let dest_host = open(OTHER, listening(), |d| d).await;
        let dest_addr = bound_locator(&dest_host).await;
        let dest_disc_hits = Arc::new(AtomicUsize::new(0));
        let dest_disc_key = String::from(node_key(&deployment(), &dest_aid).unwrap());
        let dest_disc_q = dest_host
            .session
            .native()
            .declare_queryable(dest_disc_key.clone())
            .await
            .unwrap();
        let dest_actor_key = String::from(actor_key(&deployment(), &dest_aid, PROTOCOL).unwrap());
        let dest_actor_q = dest_host
            .session
            .native()
            .declare_queryable(dest_actor_key)
            .await
            .unwrap();
        let dest_signed = sign_advertisement_for(
            &dest_aid,
            &dest_host.runtime,
            ForwardingSupport::Disabled,
            VOLATILE_V0,
        )
        .await;

        let source_disc_key = String::from(node_key(&deployment(), &source_aid).unwrap());
        let source_disc_q = dest_host
            .session
            .native()
            .declare_queryable(source_disc_key.clone())
            .await
            .unwrap();
        let redirect_signed =
            sign_redirect_advertisement(&source_aid, &dest_aid, &runtime("source-rt"), VOLATILE_V0)
                .await;

        let deny_caller = open(CALLER, connecting_to(dest_addr.clone()), |d| d).await;
        await_route_ready(deny_caller.session.native(), &source_disc_key).await;
        await_route_ready(deny_caller.session.native(), &dest_disc_key).await;

        let hits_clone = Arc::clone(&dest_disc_hits);
        let dest_disc_task = tokio::spawn(async move {
            if let Ok(query) = dest_disc_q.recv_async().await {
                hits_clone.fetch_add(1, Ordering::Release);
                query
                    .reply(query.key_expr().clone(), dest_signed.protected.as_ref())
                    .attachment(dest_signed.proof.as_ref())
                    .await
                    .unwrap();
            }
        });
        let source_disc_task = tokio::spawn(async move {
            for _ in 0..2 {
                let query = source_disc_q.recv_async().await.unwrap();
                query
                    .reply(query.key_expr().clone(), redirect_signed.protected.as_ref())
                    .attachment(redirect_signed.proof.as_ref())
                    .await
                    .unwrap();
            }
        });

        let denied = RemoteCaller::new(Arc::clone(&deny_caller), source_aid.clone(), PROTOCOL)
            .with_timeout(SHORT_TIMEOUT)
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                denied,
                Err(RemoteCallError::Refused(RemoteRefusal::RedirectDenied(
                    AuthorizationRefusal::Hosting
                )))
            ),
            "default-deny redirect must refuse RedirectDenied(Hosting): {denied:?}"
        );
        assert_eq!(dest_disc_hits.load(Ordering::Acquire), 0);
        deny_caller.close().await.unwrap();

        assert_authorized_redirect_retargets_binding(
            Arc::clone(&dest_host),
            dest_addr,
            source_aid,
            dest_aid,
            dest_actor_q,
        )
        .await;
        assert_eq!(dest_disc_hits.load(Ordering::Acquire), 1);

        source_disc_task.await.unwrap();
        dest_disc_task.await.unwrap();
        dest_host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc06_redirect_loop_and_hop_limit_refuse_pre_send() {
    timeout(BOUND, async {
        let origin_aid: NodeAid = NODE.parse().unwrap();
        let mid_aid: NodeAid = OTHER.parse().unwrap();
        let final_aid: NodeAid = OTHER_GATEWAY.parse().unwrap();
        let loop_caller = open(CALLER, listening(), |d| Double {
            inner: d
                .inner
                .with_route_cache_config(RouteCacheConfig {
                    max_redirects: NonZeroUsize::new(1).unwrap(),
                    ..RouteCacheConfig::standard()
                })
                .allow_redirect(origin_aid.clone(), mid_aid.clone())
                .allow_redirect(mid_aid.clone(), origin_aid.clone())
                .allow_redirect(mid_aid.clone(), final_aid.clone())
                .allow_redirect(origin_aid.clone(), final_aid.clone()),
            ..d
        })
        .await;
        {
            let now = loop_caller.route_time();
            let mut cache = loop_caller.route_cache.lock().unwrap();
            let v0 = AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            };
            let first = redirect_advertisement(&origin_aid, &mid_aid, &runtime("rt-a"), v0);
            let second = redirect_advertisement(&mid_aid, &origin_aid, &runtime("rt-b"), v0);
            assert_eq!(
                cache
                    .apply_advertisement(first, AuthorityTime(u64::MAX), now)
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
            assert_eq!(
                cache
                    .apply_advertisement(second, AuthorityTime(u64::MAX), now)
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
        }
        let loop_err = RemoteCaller::new(Arc::clone(&loop_caller), origin_aid.clone(), PROTOCOL)
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                loop_err,
                Err(RemoteCallError::Refused(RemoteRefusal::RedirectLoop))
            ),
            "redirect cycle must refuse RedirectLoop: {loop_err:?}"
        );

        {
            let now = loop_caller.route_time();
            let mut cache = loop_caller.route_cache.lock().unwrap();
            let v1 = AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 1,
            };
            let next = redirect_advertisement(&mid_aid, &final_aid, &runtime("rt-b"), v1);
            assert_eq!(
                cache
                    .apply_advertisement(next, AuthorityTime(u64::MAX), now)
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
        }
        let limit_err = RemoteCaller::new(Arc::clone(&loop_caller), origin_aid, PROTOCOL)
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                limit_err,
                Err(RemoteCallError::Refused(
                    RemoteRefusal::RedirectLimitExceeded
                ))
            ),
            "redirect chain beyond max_redirects must refuse RedirectLimitExceeded: {limit_err:?}"
        );
        loop_caller.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_same_secret_foreign_aid_spoof_advertisement_and_withdrawal_rejected_live() {
    timeout(BOUND, async {
        let meshes = Meshes::linked(|d| d, |d| d).await;
        let calls = Arc::new(Mutex::new(0_u64));
        let exposure = meshes
            .host
            .expose(
                PROTOCOL,
                Counting {
                    calls: Arc::clone(&calls),
                },
            )
            .await
            .unwrap();
        let _signed = publish_counter_discovery(&meshes.host, ForwardingSupport::Disabled).await;
        let host_aid: NodeAid = NODE.parse().unwrap();
        let node_disc = String::from(node_key(&deployment(), &host_aid).unwrap());
        let route_key = String::from(actor_key(&deployment(), &host_aid, PROTOCOL).unwrap());
        await_route_ready(meshes.caller.session.native(), &node_disc).await;
        await_route_ready(meshes.caller.session.native(), &route_key).await;

        let caller_ref = RemoteCaller::new(Arc::clone(&meshes.caller), host_aid.clone(), PROTOCOL);
        assert_eq!(caller_ref.call::<_, u64>("value", ()).await.unwrap(), 5);

        // Publish a same-secret foreign-AID spoofed Fenced(99) advertisement AND spoofed withdrawal
        // onto HostA's targeted discovery push channel.
        let foreign_aid: NodeAid = OTHER.parse().unwrap();
        let push_key = String::from(discovery_push_key(&deployment(), &host_aid).unwrap());
        let spoof_adv = direct_advertisement(
            &host_aid,
            &runtime("spoofed-rt"),
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(99).unwrap()),
                sequence: 0,
            },
        );
        let spoof_adv_signed = sign_custom_advertisement(&foreign_aid, &spoof_adv).await;
        meshes
            .host
            .session
            .native()
            .put(&push_key, spoof_adv_signed.protected.as_ref())
            .attachment(spoof_adv_signed.proof.as_ref())
            .congestion_control(CongestionControl::Drop)
            .await
            .unwrap();

        let spoof_wd = AdvertisementWithdrawal {
            deployment: deployment(),
            tenant: TenantId::default(),
            node: host_aid.clone(),
            runtime: meshes.host.runtime.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(99).unwrap()),
                sequence: 1,
            },
            expires_at: AuthorityTime(u64::MAX),
        };
        let spoof_wd_bytes = discovery::encode_withdrawal(&spoof_wd).unwrap();
        let foreign_signer = SimulatedMeshIdentity::new(foreign_aid, deployment(), listening(), 7);
        let spoof_wd_proof = foreign_signer
            .protect(ProtectionInput {
                protected: &spoof_wd_bytes,
                subject: ProofSubject::AdvertisementWithdrawal(&spoof_wd),
            })
            .await
            .unwrap();
        meshes
            .host
            .session
            .native()
            .put(&push_key, spoof_wd_bytes)
            .attachment(spoof_wd_proof.into_vec())
            .congestion_control(CongestionControl::Drop)
            .await
            .unwrap();

        // Give subscriber task time to receive and reject both spoofed pushes, then verify
        // honest route remains active and unaffected.
        sleep(Duration::from_millis(80)).await;
        assert_eq!(caller_ref.call::<_, u64>("value", ()).await.unwrap(), 5);
        assert_eq!(*calls.lock().unwrap(), 2);

        exposure.withdraw().await.unwrap();
        meshes.close().await;
    })
    .await
    .unwrap();
}

fn active_subscription_peers(mesh: &super::Node) -> Vec<NodeAid> {
    let subs = mesh
        .peer_subscriptions
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let PeerSubscriptions::Open { active, .. } = &*subs else {
        panic!("expected open peer subscriptions");
    };
    active.keys().cloned().collect()
}

async fn open_hub_router() -> (super::Node, String) {
    let router = open(
        GATEWAY,
        Network::router(
            endpoints(&Holder::Router, vec!["localhost:0".to_owned()]),
            None,
            deployment_roots(),
        ),
        |d| d,
    )
    .await;
    let addr = bound_locator(&router).await;
    (router, addr)
}

async fn open_client_node(
    aid: &str,
    holder: &Holder,
    router_addr: String,
    configure: impl FnOnce(Double) -> Double,
) -> super::Node {
    open(
        aid,
        Network::client(endpoints(holder, vec![router_addr]), deployment_roots()),
        configure,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_offline_target_cleanup_eviction_retirement_and_close_fencing() {
    timeout(BOUND, async {
        let (router, router_addr) = open_hub_router().await;
        let first_host =
            open_client_node(NODE, &Holder::Recipient, router_addr.clone(), |d| d).await;
        let _signed_first =
            publish_counter_discovery(&first_host, ForwardingSupport::Disabled).await;
        let second_host =
            open_client_node(OTHER, &Holder::Recipient, router_addr.clone(), |d| d).await;
        let _signed_second =
            publish_counter_discovery(&second_host, ForwardingSupport::Disabled).await;
        let caller = open_client_node(CALLER, &Holder::Caller, router_addr, |d| Double {
            inner: d.inner.with_route_cache_config(RouteCacheConfig {
                max_nodes: NonZeroUsize::new(1).unwrap(),
                ..RouteCacheConfig::standard()
            }),
            ..d
        })
        .await;
        let first_aid: NodeAid = NODE.parse().unwrap();
        let second_aid: NodeAid = OTHER.parse().unwrap();
        let offline_aid: NodeAid = OTHER_GATEWAY.parse().unwrap();

        let offline = RemoteCaller::new(Arc::clone(&caller), offline_aid.clone(), PROTOCOL)
            .with_timeout(Duration::from_millis(250))
            .call::<_, u64>("value", ())
            .await;
        assert!(matches!(
            offline,
            Err(RemoteCallError::Refused(RemoteRefusal::Unreachable))
        ));
        assert_eq!(active_subscription_peers(&caller), []);

        await_route_ready(
            caller.session.native(),
            &String::from(node_key(&deployment(), &first_aid).unwrap()),
        )
        .await;
        let _resolved_first = RemoteCaller::new(Arc::clone(&caller), first_aid.clone(), PROTOCOL)
            .resolve_route()
            .await
            .unwrap();
        assert_eq!(active_subscription_peers(&caller), vec![first_aid.clone()]);

        await_route_ready(
            caller.session.native(),
            &String::from(node_key(&deployment(), &second_aid).unwrap()),
        )
        .await;
        let _resolved_second = RemoteCaller::new(Arc::clone(&caller), second_aid.clone(), PROTOCOL)
            .resolve_route()
            .await
            .unwrap();
        assert_eq!(active_subscription_peers(&caller), vec![second_aid]);

        caller.close().await.unwrap();
        caller
            .acquire_pull_subscription(&offline_aid)
            .await
            .finish()
            .await;
        assert!(matches!(
            &*caller.peer_subscriptions.lock().unwrap(),
            PeerSubscriptions::Closed
        ));

        second_host.close().await.unwrap();
        first_host.close().await.unwrap();
        router.close().await.unwrap();
    })
    .await
    .unwrap();
}

struct FencedHostHandle {
    mesh: super::Node,
    exposure: super::super::super::Exposure,
    calls: Arc<Mutex<u64>>,
    signed: SignedDiscovery,
}

async fn open_fenced_host(router_addr: String, epoch: u64) -> FencedHostHandle {
    let mesh = open_client_node(NODE, &Holder::Recipient, router_addr, |d| Double {
        inner: d
            .inner
            .with_discovery_epoch(DiscoveryEpoch::Fenced(NonZeroU64::new(epoch).unwrap())),
        ..d
    })
    .await;
    let calls = Arc::new(Mutex::new(0_u64));
    let exposure = mesh
        .expose(
            PROTOCOL,
            Counting {
                calls: Arc::clone(&calls),
            },
        )
        .await
        .unwrap();
    let signed = publish_counter_discovery(&mesh, ForwardingSupport::Disabled).await;
    FencedHostHandle {
        mesh,
        exposure,
        calls,
        signed,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc08_fenced_epoch_supersession_and_unwithdrawn_crash_recovery() {
    timeout(BOUND, async {
        let (router, router_addr) = open_hub_router().await;
        let caller = open_client_node(CALLER, &Holder::Caller, router_addr.clone(), |d| d).await;
        let host_aid: NodeAid = NODE.parse().unwrap();

        let first = open_fenced_host(router_addr.clone(), 1).await;
        await_route_ready(
            caller.session.native(),
            &String::from(node_key(&deployment(), &host_aid).unwrap()),
        )
        .await;
        await_route_ready(
            caller.session.native(),
            &String::from(actor_key(&deployment(), &host_aid, PROTOCOL).unwrap()),
        )
        .await;

        let caller_ref = RemoteCaller::new(Arc::clone(&caller), host_aid.clone(), PROTOCOL)
            .with_timeout(SHORT_TIMEOUT);
        assert_eq!(caller_ref.call::<_, u64>("value", ()).await.unwrap(), 5);

        let pub_v1 = core::mem::replace(
            &mut *first.mesh.discovery.lock().unwrap(),
            DiscoveryPublication::Unpublished,
        );
        if let DiscoveryPublication::Published { exposure, .. } = pub_v1 {
            exposure.withdraw().await.unwrap();
        }
        first.exposure.withdraw().await.unwrap();
        first.mesh.close().await.unwrap();

        let crashed_outcome = caller_ref.call::<_, u64>("value", ()).await;
        assert!(
            matches!(
                crashed_outcome,
                Err(RemoteCallError::Uncertain(
                    RemoteUncertainty::NoReply | RemoteUncertainty::Transport
                ))
            ),
            "unwithdrawn crash must yield Uncertain: {crashed_outcome:?}"
        );

        let second = open_fenced_host(router_addr, 2).await;
        await_route_ready(
            caller.session.native(),
            &String::from(actor_key(&deployment(), &host_aid, PROTOCOL).unwrap()),
        )
        .await;
        timeout(Duration::from_secs(5), async {
            loop {
                match caller_ref.call::<_, u64>("value", ()).await {
                    Ok(5) => return,
                    Err(
                        RemoteCallError::Refused(RemoteRefusal::Unreachable)
                        | RemoteCallError::Uncertain(_),
                    ) => sleep(POLL_STEP).await,
                    other => panic!("unexpected Fenced(2) recovery outcome: {other:?}"),
                }
            }
        })
        .await
        .expect("Fenced(2) recovery succeeds");

        let push_key = String::from(discovery_push_key(&deployment(), &host_aid).unwrap());
        router
            .session
            .native()
            .put(&push_key, first.signed.protected.as_ref())
            .attachment(first.signed.proof.as_ref())
            .congestion_control(CongestionControl::Drop)
            .await
            .unwrap();
        sleep(Duration::from_millis(80)).await;
        assert_eq!(caller_ref.call::<_, u64>("value", ()).await.unwrap(), 5);
        assert_eq!(*second.calls.lock().unwrap(), 2);

        second.exposure.withdraw().await.unwrap();
        second.mesh.close().await.unwrap();
        caller.close().await.unwrap();
        router.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc03_wire_version_mismatch_refuses_pre_send() {
    timeout(BOUND, async {
        let meshes = Meshes::linked(|d| d, |d| d).await;
        let other_aid: NodeAid = OTHER.parse().unwrap();
        let route = String::from(node_key(&deployment(), &other_aid).unwrap());
        let queryable = meshes
            .host
            .session
            .native()
            .declare_queryable(route.clone())
            .await
            .unwrap();
        await_route_ready(meshes.caller.session.native(), &route).await;

        let future_wire = NonZeroU64::new(2).unwrap();
        let endpoint = AdvertisementEndpoint::try_from(route.as_str()).unwrap();
        let adv = NodeAdvertisement::new(
            NodeAdvertisementInput {
                deployment: deployment(),
                tenant: TenantId::default(),
                node: other_aid.clone(),
                runtime: runtime("rt-future"),
                version: AdvertisementVersion {
                    epoch: DiscoveryEpoch::Volatile,
                    sequence: 0,
                },
                wire_version: future_wire,
                route: AdvertisementRouteInput::Direct {
                    endpoints: vec![endpoint],
                    protocols: vec![AdvertisedProtocol {
                        protocol: protocol(),
                        schema_version: NonZeroU64::MIN,
                    }],
                    forwarding: ForwardingSupport::Disabled,
                },
                ttl_millis: NonZeroU64::new(30_000).unwrap(),
                expires_at: AuthorityTime(u64::MAX),
            },
            AdvertisementLimits::standard(),
        )
        .unwrap();
        let signed = sign_custom_advertisement(&other_aid, &adv).await;
        let responder = tokio::spawn(async move {
            let query = queryable.recv_async().await.unwrap();
            query
                .reply(query.key_expr().clone(), signed.protected.as_ref())
                .attachment(signed.proof.as_ref())
                .await
                .unwrap();
        });

        let outcome = RemoteCaller::new(Arc::clone(&meshes.caller), other_aid, PROTOCOL)
            .with_timeout(SHORT_TIMEOUT)
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                outcome,
                Err(RemoteCallError::Refused(RemoteRefusal::Incompatible(
                    CompatibilityRefusal::WireVersionMismatch {
                        expected,
                        advertised,
                    }
                ))) if expected == discovery::DEFAULT_RPC_WIRE_VERSION && advertised == future_wire
            ),
            "wire_version=2 advertisement must fail WireVersionMismatch pre-send: {outcome:?}"
        );
        responder.await.unwrap();
        meshes.close().await;
    })
    .await
    .unwrap();
}

/// Custom provider whose `verify` succeeds with a far-future `claims.expires_at`
/// even when the decoded `NodeAdvertisement.expires_at()` has already passed.
struct LongClaimExpiryIdentity {
    inner: SimulatedMeshIdentity,
    clock: AuthorityTime,
}

impl MeshIdentity for LongClaimExpiryIdentity {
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
        self.inner.assurance()
    }

    fn authority_time(&self) -> AuthorityTime {
        self.clock
    }

    async fn protect<'a>(
        &'a self,
        input: ProtectionInput<'a>,
    ) -> Result<Box<[u8]>, SimulatedProofError> {
        self.inner.protect(input).await
    }

    async fn verify<'a>(
        &'a self,
        input: VerificationInput<'a>,
    ) -> Result<Arc<EvidenceClaims>, VerificationFailure<SimulatedProofError>> {
        let verified = self.inner.verify(input).await?;
        let mut claims = Arc::try_unwrap(verified).expect("sole owner of test claims");
        claims.expires_at = AuthorityTime(u64::MAX);
        Ok(Arc::new(claims))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc06_transitive_two_hop_redirect_denies_unauthorized_root_edge_pre_pull() {
    timeout(BOUND, async {
        let origin_aid: NodeAid = NODE.parse().unwrap();
        let mid_aid: NodeAid = OTHER.parse().unwrap();
        let final_aid: NodeAid = OTHER_GATEWAY.parse().unwrap();

        let host = open(OTHER, listening(), |d| d).await;
        let host_addr = bound_locator(&host).await;
        let final_hits = Arc::new(AtomicUsize::new(0));
        let final_key = String::from(node_key(&deployment(), &final_aid).unwrap());
        let final_q = host
            .session
            .native()
            .declare_queryable(final_key.clone())
            .await
            .unwrap();
        let hits_clone = Arc::clone(&final_hits);
        let final_task = tokio::spawn(async move {
            if let Ok(_query) = final_q.recv_async().await {
                hits_clone.fetch_add(1, Ordering::Release);
            }
        });

        // Allow (origin -> mid) and (mid -> final), but DENY transitive (origin -> final).
        let caller = open(CALLER, connecting_to(host_addr), |d| Double {
            inner: d
                .inner
                .allow_redirect(origin_aid.clone(), mid_aid.clone())
                .allow_redirect(mid_aid.clone(), final_aid.clone()),
            ..d
        })
        .await;
        await_route_ready(caller.session.native(), &final_key).await;
        {
            let now = caller.route_time();
            let mut cache = caller.route_cache.lock().unwrap();
            let hop1 = redirect_advertisement(&origin_aid, &mid_aid, &runtime("rt-a"), VOLATILE_V0);
            let hop2 = redirect_advertisement(&mid_aid, &final_aid, &runtime("rt-b"), VOLATILE_V0);
            assert_eq!(
                cache
                    .apply_advertisement(hop1, AuthorityTime(u64::MAX), now)
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
            assert_eq!(
                cache
                    .apply_advertisement(hop2, AuthorityTime(u64::MAX), now)
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
        }

        let refused = RemoteCaller::new(Arc::clone(&caller), origin_aid, PROTOCOL)
            .with_timeout(SHORT_TIMEOUT)
            .call::<_, u64>("value", ())
            .await;
        assert!(
            matches!(
                refused,
                Err(RemoteCallError::Refused(RemoteRefusal::RedirectDenied(
                    AuthorizationRefusal::Hosting
                )))
            ),
            "2-hop redirect lacking transitive (addressed, hop) grant must refuse pre-pull: {refused:?}"
        );
        assert_eq!(
            final_hits.load(Ordering::Acquire),
            0,
            "denied transitive hop must never trigger a pull to the final target"
        );
        final_task.abort();
        caller.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

fn direct_adv_with_endpoint_and_expiry(
    node: &NodeAid,
    rt: &str,
    endpoint_str: &str,
    expires_at: AuthorityTime,
) -> NodeAdvertisement {
    NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment(),
            tenant: TenantId::default(),
            node: node.clone(),
            runtime: runtime(rt),
            version: VOLATILE_V0,
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![AdvertisementEndpoint::try_from(endpoint_str).unwrap()],
                protocols: vec![AdvertisedProtocol {
                    protocol: protocol(),
                    schema_version: NonZeroU64::MIN,
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: NonZeroU64::new(30_000).unwrap(),
            expires_at,
        },
        AdvertisementLimits::standard(),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_direct_endpoint_self_binding_and_message_expiry_reject_bad_advertisements() {
    timeout(BOUND, async {
        let host_aid: NodeAid = NODE.parse().unwrap();
        let other_aid: NodeAid = OTHER.parse().unwrap();

        let checker = open(CALLER, listening(), |d| d).await;
        let foreign_ep = String::from(node_key(&deployment(), &other_aid).unwrap());
        let bad_ep_adv = direct_adv_with_endpoint_and_expiry(
            &host_aid,
            "rt-foreign-ep",
            &foreign_ep,
            AuthorityTime(u64::MAX),
        );
        let bad_ep_signed = sign_custom_advertisement(&host_aid, &bad_ep_adv).await;
        assert!(
            checker
                .verify_discovery_message(
                    &host_aid,
                    &bad_ep_signed.protected,
                    &bad_ep_signed.proof
                )
                .await
                .is_none(),
            "Direct advertisement lacking node_key(deployment, adv.node()) must fail verification"
        );
        checker.close().await.unwrap();

        let own_ep = String::from(node_key(&deployment(), &host_aid).unwrap());
        let expired_adv = direct_adv_with_endpoint_and_expiry(
            &host_aid,
            "rt-expired",
            &own_ep,
            AuthorityTime(50),
        );
        let expired_signed = sign_custom_advertisement(&host_aid, &expired_adv).await;
        let long_claims_mesh = Mesh::open(
            LongClaimExpiryIdentity {
                inner: SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    listening(),
                    7,
                )
                .with_authority_time(AuthorityTime(0)),
                clock: AuthorityTime(100),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap();
        assert!(
            long_claims_mesh
                .verify_discovery_message(
                    &host_aid,
                    &expired_signed.protected,
                    &expired_signed.proof
                )
                .await
                .is_none(),
            "expired advertisement must fail verify_discovery_message even if claims.expires_at is u64::MAX"
        );
        long_claims_mesh.close().await.unwrap();
    })
    .await
    .unwrap();
}

async fn assert_full_cache_preserves_fenced_watermark(max_nodes: usize) {
    let gw_aid: NodeAid = GATEWAY.parse().unwrap();
    let tgt_aid: NodeAid = NODE.parse().unwrap();
    let caller = open(CALLER, listening(), |d| Double {
        inner: d.inner.with_route_cache_config(RouteCacheConfig {
            max_nodes: NonZeroUsize::new(max_nodes).unwrap(),
            ..RouteCacheConfig::standard()
        }),
        ..d
    })
    .await;

    let fenced2_adv = direct_advertisement(
        &tgt_aid,
        &runtime("tgt-v2"),
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(2).unwrap()),
            sequence: 0,
        },
    );
    let past_time = crate::ports::identity::RouteTime {
        monotonic_millis: 0,
        authority: AuthorityTime(0),
    };
    {
        let mut cache = caller.route_cache.lock().unwrap();
        assert_eq!(
            cache
                .apply_advertisement(fenced2_adv, AuthorityTime(u64::MAX), past_time)
                .outcome,
            RouteUpdateOutcome::Accepted
        );
        if max_nodes > 1 {
            let filler_aid: NodeAid = OTHER.parse().unwrap();
            let filler = direct_advertisement(
                &filler_aid,
                &runtime("filler"),
                ForwardingSupport::Disabled,
                VOLATILE_V0,
            );
            assert_eq!(
                cache
                    .apply_advertisement(filler, AuthorityTime(u64::MAX), caller.route_time())
                    .outcome,
                RouteUpdateOutcome::Accepted
            );
        }
    }
    let sub_guard = caller.acquire_pull_subscription(&tgt_aid).await;
    sub_guard.finish().await;
    assert!(active_subscription_peers(&caller).contains(&tgt_aid));

    let gw_stale = sign_advertisement_for(
        &gw_aid,
        &runtime("gw-stale"),
        ForwardingSupport::Disabled,
        VOLATILE_V0,
    )
    .await;
    let tgt_stale = sign_advertisement_for(
        &tgt_aid,
        &runtime("tgt-v1"),
        ForwardingSupport::Disabled,
        AdvertisementVersion {
            epoch: DiscoveryEpoch::Fenced(NonZeroU64::new(1).unwrap()),
            sequence: 0,
        },
    )
    .await;
    let bundle = encode_gateway_discovery_bundle(&gw_stale, &tgt_stale).unwrap();
    let proto = protocol();
    let req = CompatibilityRequirement {
        deployment: caller.identity.deployment(),
        tenant: caller.identity.tenant(),
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        protocol: &proto,
        schema_version: NonZeroU64::new(2).unwrap(),
    };
    let admission = caller
        .admit_gateway_discovery_bundle(&gw_aid, &tgt_aid, &req, &bundle)
        .await;
    assert!(
        matches!(admission, GatewayBundleAdmission::Ignore),
        "stale Fenced(1) gateway bundle must be Ignored (not Ready or Incompatible) for max_nodes={max_nodes}: {admission:?}"
    );
    assert!(
        active_subscription_peers(&caller).contains(&tgt_aid),
        "rejected stale bundle must never tear down target's active withdrawal subscription"
    );
    caller.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_full_cache_gateway_bundle_preserves_fenced_watermark() {
    timeout(BOUND, async {
        assert_full_cache_preserves_fenced_watermark(1).await;
        assert_full_cache_preserves_fenced_watermark(2).await;
    })
    .await
    .unwrap();
}

async fn open_long_claim_gateway(target_addr: String) -> Arc<Mesh<LongClaimExpiryIdentity>> {
    let network = Network::peer(
        Some(endpoints(&Holder::Router, vec!["localhost:0".to_owned()])),
        Some(endpoints(&Holder::Caller, vec![target_addr])),
        deployment_roots(),
    );
    Arc::new(
        Mesh::open(
            LongClaimExpiryIdentity {
                inner: SimulatedMeshIdentity::new(
                    GATEWAY.parse().unwrap(),
                    deployment(),
                    network,
                    7,
                )
                .with_authority_time(AuthorityTime(0)),
                clock: AuthorityTime(100),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_gateway_skips_expired_and_redirect_target_advertisements() {
    timeout(BOUND, async {
        let target_aid: NodeAid = NODE.parse().unwrap();
        let redirect_to: NodeAid = OTHER.parse().unwrap();
        let target_host = open(NODE, listening(), |d| d).await;
        let target_addr = bound_locator(&target_host).await;
        let target_disc_key = String::from(node_key(&deployment(), &target_aid).unwrap());
        let target_q = target_host
            .session
            .native()
            .declare_queryable(target_disc_key.clone())
            .await
            .unwrap();
        let expired_adv = direct_adv_with_endpoint_and_expiry(
            &target_aid,
            "tgt-expired",
            &target_disc_key,
            AuthorityTime(50),
        );
        let expired_signed = sign_custom_advertisement(&target_aid, &expired_adv).await;
        let redirect_signed = sign_redirect_advertisement(
            &target_aid,
            &redirect_to,
            &runtime("tgt-redir"),
            VOLATILE_V0,
        )
        .await;
        let direct_signed = sign_advertisement_for(
            &target_aid,
            &target_host.runtime,
            ForwardingSupport::Disabled,
            VOLATILE_V0,
        )
        .await;
        let target_responder = tokio::spawn(async move {
            let query = target_q.recv_async().await.unwrap();
            for reply in [&expired_signed, &redirect_signed, &direct_signed] {
                query
                    .reply(query.key_expr().clone(), reply.protected.as_ref())
                    .attachment(reply.proof.as_ref())
                    .await
                    .unwrap();
            }
        });

        let gateway = open_long_claim_gateway(target_addr).await;
        let gw_addr = bound_locator(&gateway).await;
        let gw_prepared = gateway
            .prepare_advertisement(
                vec![AdvertisedProtocol {
                    protocol: protocol(),
                    schema_version: NonZeroU64::MIN,
                }],
                ForwardingSupport::Enabled,
            )
            .await
            .unwrap();
        gateway.publish_discovery(gw_prepared).await.unwrap();
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard())
            .await
            .unwrap();
        let caller = open(CALLER, connecting_to(gw_addr), |d| d).await;
        await_route_ready(gateway.session.native(), &target_disc_key).await;
        await_route_ready(
            caller.session.native(),
            &String::from(gateway_discover_key(&deployment(), &GATEWAY.parse().unwrap()).unwrap()),
        )
        .await;

        let resolved = RemoteCaller::new(Arc::clone(&caller), target_aid, PROTOCOL)
            .via(GATEWAY.parse().unwrap())
            .resolve_route()
            .await
            .unwrap();
        assert_eq!(resolved.host_runtime, target_host.runtime);
        target_responder.await.unwrap();
        for exposure in gw_exposures.into_iter().rev() {
            exposure.withdraw().await.unwrap();
        }
        caller.close().await.unwrap();
        gateway.close().await.unwrap();
        target_host.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disc07_concurrent_pulls_share_subscription_without_premature_teardown() {
    timeout(BOUND, async {
        let caller = open(CALLER, listening(), |d| d).await;
        let peer_aid: NodeAid = OTHER.parse().unwrap();

        let guard1 = caller.acquire_pull_subscription(&peer_aid).await;
        let guard2 = caller.acquire_pull_subscription(&peer_aid).await;
        assert_eq!(active_subscription_peers(&caller), vec![peer_aid.clone()]);

        guard1.finish().await;
        assert_eq!(
            active_subscription_peers(&caller),
            vec![peer_aid.clone()],
            "first pull exiting while a second pull is still in flight must not retire subscription"
        );

        guard2.finish().await;
        assert_eq!(active_subscription_peers(&caller), []);

        let guard3 = caller.acquire_pull_subscription(&peer_aid).await;
        assert_eq!(active_subscription_peers(&caller), vec![peer_aid]);
        drop(guard3);
        assert_eq!(active_subscription_peers(&caller), []);

        caller.close().await.unwrap();
    })
    .await
    .unwrap();
}
