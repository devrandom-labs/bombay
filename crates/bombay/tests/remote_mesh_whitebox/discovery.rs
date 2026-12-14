//! Layer 3 live mTLS Zenoh authenticated discovery witnesses (`DISC-02, 03, 05..08`).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox discovery tests assert setup and acquired live outcomes"
)]

use core::num::{NonZeroU64, NonZeroUsize};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::Value;
use tokio::time::{sleep, timeout};
use zenoh::qos::CongestionControl;

use super::super::super::forwarding::{ForwardingConfig, gateway_discover_key};
use super::super::super::peer_discovery::{
    DiscoveryPublication, PeerSubscriptions, SignedDiscovery, discovery_push_key,
    encode_gateway_discovery_bundle,
};
use super::super::{
    MeshIdentity, RemoteCallError, RemoteCaller, RemoteRefusal, RemoteUncertainty, actor_key,
    discovery, node_key,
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
    CompatibilityRefusal, DiscoveryEpoch, ForwardingSupport, NodeAdvertisement,
    NodeAdvertisementInput, NodeAid, ProofSubject, ProtectionInput, RouteCacheConfig,
    RouteUpdateOutcome, RuntimeSessionId, TenantId,
};
use crate::remote::{Network, request_binding};
use crate::remote_adapter::envelope;
use crate::testing::SimulatedMeshIdentity;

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

async fn sign_redirect_advertisement(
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
        let gw_signed = publish_counter_discovery(&gateway, ForwardingSupport::Enabled).await;
        let gw_exposures = gateway
            .expose_gateway(ForwardingConfig::standard(), gw_signed)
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

async fn assert_authorized_redirect_retargets_binding(
    dest_host: super::Node,
    dest_addr: String,
    source_aid: NodeAid,
    dest_aid: NodeAid,
    dest_actor_q: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
) {
    let allow_caller = open(CALLER, connecting_to(dest_addr), |d| Double {
        inner: d.inner.allow_redirect(source_aid.clone(), dest_aid.clone()),
        ..d
    })
    .await;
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
            crate::ports::identity::PrincipalAid::from(expected_dest)
        );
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
        caller.ensure_peer_subscription(&offline_aid).await;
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
