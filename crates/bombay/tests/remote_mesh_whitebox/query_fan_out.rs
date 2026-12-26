//! Whitebox live mTLS Zenoh fan-out tests for single-peer forged-`Accepted` fault isolation
//! and zero-barrier deterministic redirect deduplication (`QUERY-01..04`).
#![allow(
    clippy::unwrap_used,
    reason = "whitebox live mTLS tests assert exact setup and protocol outcomes"
)]

use core::convert::Infallible;
use core::future::{Future, ready};
use core::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::super::super::discovery;
use super::super::super::envelope::SignedDiscovery;
use super::super::super::query_execution::{FanOutCaller, FanOutReadOptions};
use super::super::{
    CallOutput, InboundCall, Mesh, MeshIdentity, RemoteCallError, RemoteRefusal, RemoteUncertainty,
    Responder, ResponderFailure, actor_key, node_key,
};
use super::network_support::certificates::{Holder, deployment_roots, endpoints};
use super::{
    BOUND, CALLER, Double, NODE, OTHER, PROTOCOL, await_route_ready, bound_locator,
    counter_operation_policy, counter_permission, deployment, listening, open, protocol,
    publish_protocols_discovery,
};
use crate::domain::wire::query::{
    CollectionCompleteness, OperationMutability, QueryCollectionError, QueryRefusal,
    ResponderIdentity,
};
use crate::ports::identity::{
    AdvertisementLimits, AdvertisementRouteInput, AdvertisementVersion, AuthorityTime,
    CompatibilityRequirement, DeploymentMode, DiscoveryEpoch, ForwardingSupport, NodeAdvertisement,
    NodeAdvertisementInput, NodeAid, OperationPermission, ProofSubject, ProtectionInput,
    RouteResolution, RuntimeSessionId, TenantId,
};
use crate::remote::Network;
use crate::remote_adapter::envelope;
use crate::testing::SimulatedMeshIdentity;

const ALIAS_ONE: &str = "EGVsaWFzLTEAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ALIAS_TWO: &str = "EGVsaWFzLTIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

struct ConstantValueResponder {
    value: u64,
}

impl Responder for ConstantValueResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        counter_operation_policy(method).map(|policy| policy.mutability)
    }

    fn respond(&self, _call: InboundCall) -> impl Future<Output = Result<CallOutput, Infallible>> {
        ready(Ok(CallOutput::encode(&self.value).unwrap()))
    }
}

async fn sign_redirect(
    from: &NodeAid,
    to: &NodeAid,
    runtime_id: &RuntimeSessionId,
) -> SignedDiscovery {
    let adv = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment(),
            tenant: TenantId::default(),
            node: from.clone(),
            runtime: runtime_id.clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
            wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
            route: AdvertisementRouteInput::Redirect { target: to.clone() },
            ttl_millis: NonZeroU64::new(30_000).unwrap(),
            expires_at: AuthorityTime(u64::MAX),
        },
        AdvertisementLimits::standard(),
    )
    .unwrap();
    let signer = SimulatedMeshIdentity::new(from.clone(), deployment(), listening(), 7);
    let protected = discovery::encode_advertisement(&adv).unwrap();
    let proof = signer
        .protect(ProtectionInput {
            protected: &protected,
            subject: ProofSubject::NodeAdvertisement(&adv),
        })
        .await
        .unwrap();
    SignedDiscovery {
        protected: Arc::from(protected),
        proof: Arc::from(proof),
    }
}

async fn assert_forged_accepted_isolation(
    caller: &Arc<Mesh<SimulatedMeshIdentity>>,
    rogue: &Arc<Mesh<Double>>,
    node_aid: &NodeAid,
    other_aid: &NodeAid,
) {
    let rogue_route = actor_key(&deployment(), other_aid, PROTOCOL).unwrap();
    let rogue_queryable = rogue
        .session
        .native()
        .declare_queryable(rogue_route.as_str())
        .complete(false)
        .await
        .unwrap();
    await_route_ready(caller.session.native(), rogue_route.as_str()).await;

    let rogue_mesh = Arc::clone(rogue);
    let rogue_task = tokio::spawn(async move {
        let query = rogue_queryable.recv_async().await.unwrap();
        let protected = query.payload().unwrap().to_bytes();
        let decoded = envelope::decode_request_head(&protected).unwrap();
        let accepted = envelope::encode_accepted_reply(
            &decoded.binding,
            &ResponderIdentity {
                host: decoded.binding.target.clone(),
                epoch: None,
            },
        )
        .unwrap();
        let sealed = rogue_mesh
            .seal(accepted, ProofSubject::Reply(&decoded.binding))
            .await
            .unwrap();
        query
            .reply(query.key_expr().clone(), sealed.protected)
            .attachment(sealed.proof.as_ref())
            .await
            .unwrap();
        drop(query);
    });

    let isolated = FanOutCaller::new(
        Arc::clone(caller),
        vec![node_aid.clone(), other_aid.clone()],
        PROTOCOL,
        NonZeroU64::MIN,
        counter_operation_policy,
    )
    .unwrap()
    .read_fan_out::<_, u64>("value", ())
    .await
    .unwrap();
    rogue_task.await.unwrap();

    assert_eq!(isolated.completeness, CollectionCompleteness::Complete);
    assert_eq!(isolated.replies.len(), 1);
    assert_eq!(isolated.replies[0].responder.host.node, *node_aid);
    assert_eq!(isolated.replies[0].output, 77);
    assert_eq!(isolated.failures.len(), 1);
    assert_eq!(isolated.failures[0].peer, *other_aid);
    assert!(
        matches!(
            isolated.failures[0].error,
            RemoteCallError::Uncertain(RemoteUncertainty::QueryProtocol(
                QueryCollectionError::UnexpectedMilestone
            ))
        ),
        "expected UnexpectedMilestone isolated in PeerReadFailure, got {:?}",
        isolated.failures[0].error
    );
}

async fn spawn_redirect_responder(
    host: &Arc<Mesh<Double>>,
    caller: &Arc<Mesh<SimulatedMeshIdentity>>,
    alias_aid: &NodeAid,
    node_aid: &NodeAid,
) -> tokio::task::JoinHandle<()> {
    let key = node_key(&deployment(), alias_aid).unwrap();
    let queryable = host
        .session
        .native()
        .declare_queryable(key.as_str())
        .await
        .unwrap();
    await_route_ready(caller.session.native(), key.as_str()).await;
    let signed = sign_redirect(alias_aid, node_aid, &host.runtime).await;
    tokio::spawn(async move {
        while let Ok(query) = queryable.recv_async().await {
            drop(
                query
                    .reply(query.key_expr().clone(), signed.protected.as_ref())
                    .attachment(signed.proof.as_ref())
                    .await,
            );
        }
    })
}

async fn assert_single_winner_duplicate_redirect(
    caller: &Arc<Mesh<SimulatedMeshIdentity>>,
    peers: Vec<NodeAid>,
    expected_winner: &NodeAid,
    expected_failed_peer: Option<&NodeAid>,
) {
    let outcome = FanOutCaller::new(
        Arc::clone(caller),
        peers,
        PROTOCOL,
        NonZeroU64::MIN,
        counter_operation_policy,
    )
    .unwrap()
    .read_fan_out::<_, u64>("value", ())
    .await
    .unwrap();
    assert_eq!(outcome.replies.len(), 1);
    assert_eq!(outcome.replies[0].responder.host.node, *expected_winner);
    assert_eq!(outcome.replies[0].output, 77);
    assert_eq!(outcome.failures.len(), 1);
    if let Some(failed_peer) = expected_failed_peer {
        assert_eq!(outcome.failures[0].peer, *failed_peer);
    }
    assert!(matches!(
        outcome.failures[0].error,
        RemoteCallError::Refused(RemoteRefusal::Query(QueryRefusal::DuplicateFanOutTarget))
    ));
}

async fn assert_zero_barrier_redirect_dedup(
    caller: &Arc<Mesh<SimulatedMeshIdentity>>,
    host: &Arc<Mesh<Double>>,
    node_aid: &NodeAid,
    alias_one_aid: &NodeAid,
    alias_two_aid: &NodeAid,
) {
    let alias_one_task = spawn_redirect_responder(host, caller, alias_one_aid, node_aid).await;
    let alias_two_task = spawn_redirect_responder(host, caller, alias_two_aid, node_aid).await;

    assert_single_winner_duplicate_redirect(
        caller,
        vec![alias_one_aid.clone(), node_aid.clone()],
        node_aid,
        Some(alias_one_aid),
    )
    .await;
    assert_single_winner_duplicate_redirect(
        caller,
        vec![alias_one_aid.clone(), alias_two_aid.clone()],
        node_aid,
        None,
    )
    .await;

    alias_one_task.abort();
    alias_two_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fan_out_isolates_single_peer_forged_accepted_and_deduplicates_redirects_without_barrier() {
    timeout(BOUND, async {
        let host = open(
            NODE,
            Network::router(
                endpoints(&Holder::Router, vec!["localhost:0".to_owned()]),
                None,
                deployment_roots(),
            ),
            |d| d,
        )
        .await;
        let address = bound_locator(&host).await;
        let rogue = open(
            OTHER,
            Network::client(
                endpoints(&Holder::Caller, vec![address.clone()]),
                deployment_roots(),
            ),
            |d| d,
        )
        .await;

        let alias_one_aid: NodeAid = ALIAS_ONE.parse().unwrap();
        let alias_two_aid: NodeAid = ALIAS_TWO.parse().unwrap();
        let node_aid: NodeAid = NODE.parse().unwrap();
        let other_aid: NodeAid = OTHER.parse().unwrap();

        let caller = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    Network::client(
                        endpoints(&Holder::Caller, vec![address]),
                        deployment_roots(),
                    ),
                    7,
                )
                .allow_redirect(alias_one_aid.clone(), node_aid.clone())
                .allow_redirect(alias_two_aid.clone(), node_aid.clone()),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );

        let exposure = host
            .expose(PROTOCOL, ConstantValueResponder { value: 77 })
            .await
            .unwrap();
        let _host_disc =
            publish_protocols_discovery(&host, &[PROTOCOL], ForwardingSupport::Disabled).await;
        let _rogue_disc =
            publish_protocols_discovery(&rogue, &[PROTOCOL], ForwardingSupport::Disabled).await;

        let host_route = actor_key(&deployment(), &node_aid, PROTOCOL).unwrap();
        await_route_ready(caller.session.native(), host_route.as_str()).await;

        assert_forged_accepted_isolation(&caller, &rogue, &node_aid, &other_aid).await;
        assert_zero_barrier_redirect_dedup(
            &caller,
            &host,
            &node_aid,
            &alias_one_aid,
            &alias_two_aid,
        )
        .await;

        exposure.withdraw().await.unwrap();
        caller.close().await.unwrap();
        rogue.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

/// Answers `value` once the overloaded peer has shed its own call.
struct AfterShedResponder {
    value: u64,
    shed: Arc<Semaphore>,
}

impl Responder for AfterShedResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        counter_operation_policy(method).map(|policy| policy.mutability)
    }

    async fn respond(&self, _call: InboundCall) -> Result<CallOutput, Infallible> {
        self.shed.acquire().await.unwrap().forget();
        Ok(CallOutput::encode(&self.value).unwrap())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the responder shed the call")]
struct Shed;

/// Sheds every call, proving its method never ran.
struct ShedResponder {
    shed: Arc<Semaphore>,
}

impl Responder for ShedResponder {
    type Error = Shed;

    fn failure(&self, _error: &Shed) -> ResponderFailure {
        ResponderFailure::Overloaded
    }

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn mutability(&self, method: &str) -> Option<OperationMutability> {
        counter_operation_policy(method).map(|policy| policy.mutability)
    }

    fn respond(&self, _call: InboundCall) -> impl Future<Output = Result<CallOutput, Shed>> {
        self.shed.add_permits(2);
        ready(Err(Shed))
    }
}

fn assert_only_the_shed_peer_failed(
    failures: &[super::super::super::query_execution::PeerReadFailure<
        <SimulatedMeshIdentity as MeshIdentity>::Error,
    >],
    shed_aid: &NodeAid,
) {
    for failure in failures {
        assert_eq!(failure.peer, *shed_aid);
        assert!(
            matches!(failure.error, RemoteCallError::Overloaded),
            "expected the authenticated overload, got {:?}",
            failure.error
        );
    }
}

fn assert_route_still_cached(caller: &Mesh<SimulatedMeshIdentity>, peer: &NodeAid) {
    let protocol = protocol();
    let requirement = CompatibilityRequirement {
        deployment: caller.identity.deployment(),
        tenant: caller.identity.tenant(),
        wire_version: discovery::DEFAULT_RPC_WIRE_VERSION,
        protocol: &protocol,
        schema_version: NonZeroU64::MIN,
    };
    let cache = caller.route_cache.lock().unwrap();
    assert!(
        matches!(
            cache.resolve(peer, &requirement, caller.route_time()),
            RouteResolution::Ready { .. }
        ),
        "an overloaded peer answered: its route must stay cached"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fan_out_keeps_every_healthy_reply_and_the_route_of_an_overloaded_peer() {
    timeout(BOUND, async {
        let host = open(
            NODE,
            Network::router(
                endpoints(&Holder::Router, vec!["localhost:0".to_owned()]),
                None,
                deployment_roots(),
            ),
            |d| d,
        )
        .await;
        let address = bound_locator(&host).await;
        let client = || {
            Network::client(
                endpoints(&Holder::Caller, vec![address.clone()]),
                deployment_roots(),
            )
        };
        let second = open(OTHER, client(), |d| d).await;
        let shedding = open(ALIAS_ONE, client(), |d| d).await;
        let caller = Arc::new(
            Mesh::open(
                SimulatedMeshIdentity::new(CALLER.parse().unwrap(), deployment(), client(), 7),
                DeploymentMode::ExplicitTest,
            )
            .await
            .unwrap(),
        );
        let node_aid: NodeAid = NODE.parse().unwrap();
        let other_aid: NodeAid = OTHER.parse().unwrap();
        let shed_aid: NodeAid = ALIAS_ONE.parse().unwrap();

        let shed = Arc::new(Semaphore::new(0));
        let healthy = |value| AfterShedResponder {
            value,
            shed: Arc::clone(&shed),
        };
        let first_exposure = host.expose(PROTOCOL, healthy(77)).await.unwrap();
        let second_exposure = second.expose(PROTOCOL, healthy(78)).await.unwrap();
        let shed_exposure = shedding
            .expose(
                PROTOCOL,
                ShedResponder {
                    shed: Arc::clone(&shed),
                },
            )
            .await
            .unwrap();
        let _first_discovery =
            publish_protocols_discovery(&host, &[PROTOCOL], ForwardingSupport::Disabled).await;
        let _second_discovery =
            publish_protocols_discovery(&second, &[PROTOCOL], ForwardingSupport::Disabled).await;
        let _shed_discovery =
            publish_protocols_discovery(&shedding, &[PROTOCOL], ForwardingSupport::Disabled).await;
        for peer in [&node_aid, &other_aid, &shed_aid] {
            let route = actor_key(&deployment(), peer, PROTOCOL).unwrap();
            await_route_ready(caller.session.native(), route.as_str()).await;
        }
        let fan_out = |peers: Vec<NodeAid>| {
            FanOutCaller::new(
                Arc::clone(&caller),
                peers,
                PROTOCOL,
                NonZeroU64::MIN,
                counter_operation_policy,
            )
            .unwrap()
            .with_options(
                FanOutReadOptions::standard().with_max_responders(NonZeroUsize::new(2).unwrap()),
            )
        };

        // Three peers, two responder slots: the overloaded peer settles
        // first and must not hold a slot a healthy reply needs.
        let bounded = fan_out(vec![shed_aid.clone(), node_aid.clone(), other_aid.clone()])
            .read_fan_out::<_, u64>("value", ())
            .await
            .unwrap();
        let mut outputs: Vec<u64> = bounded.replies.iter().map(|reply| reply.output).collect();
        outputs.sort_unstable();
        assert_eq!(outputs, [77, 78]);
        assert_eq!(bounded.denials.len(), 0);
        assert_only_the_shed_peer_failed(&bounded.failures, &shed_aid);
        assert_route_still_cached(&caller, &shed_aid);

        // Alone, the overloaded peer is one isolated failure, never a denial.
        let alone = fan_out(vec![shed_aid.clone()])
            .read_fan_out::<_, u64>("value", ())
            .await
            .unwrap();
        assert_eq!(alone.replies.len(), 0);
        assert_eq!(alone.denials.len(), 0);
        assert_eq!(alone.failures.len(), 1);
        assert_only_the_shed_peer_failed(&alone.failures, &shed_aid);
        assert_eq!(alone.completeness, CollectionCompleteness::Complete);
        assert_route_still_cached(&caller, &shed_aid);

        shed_exposure.withdraw().await.unwrap();
        second_exposure.withdraw().await.unwrap();
        first_exposure.withdraw().await.unwrap();
        caller.close().await.unwrap();
        shedding.close().await.unwrap();
        second.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}
