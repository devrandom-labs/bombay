//! Whitebox NET1 acceptance witnesses (`R02`, `R03`, `R04`, `R06`, `R11`, `R12`, `R18`, `C-04`).
//!
//! Covers wire-envelope canonicality and proof binding, volatile restart fencing,
//! exhaustive 18-field reply correlation falsification, separated transport/admission/processing
//! stages without local error leakage, authorized remote `Stop` over held activation work,
//! exact 64-slot replay window + reconnect + `u64::MAX` exhaustion, coexisting `MeshCloseError`
//! conservation, and old-generation `Sealed` replay/reply isolation.
#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::BTreeSet;
use std::error::Error;
use std::sync::{Arc, Mutex, PoisonError};

use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::supervisor::roster::{
    self, CapabilityResult, FailureReaction, FixedCommand, FixedSupervisor, Recovery,
    RecoveryPolicy, Strategy,
};
use behavior_actors::worker::{
    OrderedRoles, RestartLimit, RestartRelease, StartupLimit, StartupPlan, WorkerSource,
    WorkerSubmission,
};
use behavior_actors::{Exit, StopOnShutdown};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::time::{sleep, timeout};
use zenoh::query::{ConsolidationMode, QueryTarget};

use super::super::super::forwarding::{gateway_discover_key, gateway_forward_key};
use super::super::super::peer_discovery::{DiscoveryPublication, encode_gateway_discovery_bundle};
use super::super::{
    Admission, CallOutput, Exposure, InboundCall, InboundRefusal, Mesh, MeshCloseError,
    MeshIdentity, RemoteCallError, RemoteCaller, RemoteRefusal, RemoteUncertainty, Responder,
    Retaining, RouteCompleteness, retaining,
};
use super::network_support::network::reserve_listener;
use super::{
    BOUND, CALLER, Counting, Double, GATEWAY, Gated, Meshes, NODE, Node, OTHER, OTHER_GATEWAY,
    PROTOCOL, ROOT_ISSUER, await_route_ready, await_route_withdrawn, bound_locator, connecting_to,
    counter_permission, deployment, listening, open, protocol, publish_counter_discovery,
    publish_protocols_discovery, runtime, sign_advertisement_for,
};
use crate::actors::ActorExt as _;
use crate::behavior::{
    Actions, Behavior, BehaviorActed, EstablishedDelivery, EstablishedRecipient, MessageProtocol,
    Never,
};
use crate::composition::replies::ExactReplies;
use crate::domain::auth::{
    AdvertisementVersion, DiscoveryEpoch, ForwardingSupport, ReplayRefusal, RequestSequence,
    SequenceExhausted,
};
use crate::domain::wire::key::{self, QueryKey};
use crate::local::endpoint::ActorRef;
use crate::ports::identity::ActorHost;
use crate::ports::identity::{
    ActorName, AuthorityTime, AuthorizationDenial, DeploymentId, DeploymentMode, EvidenceClaims,
    ForwardingProvenance, IdentityAssurance, NodeAid, OperationName, OperationPermission,
    PrincipalAid, ProofEvidence, ProofSubject, ProtectionInput, ProtocolName, RequestBinding,
    TenantId, VerificationContext, VerificationEpoch, VerificationFailure, VerificationInput,
};
use crate::prelude::RemoteActor as _;
use crate::remote::ConnectionEndpoints;
use crate::remote::{Network, request_binding};
use crate::remote_adapter::ExposureReach;
use crate::remote_adapter::envelope::{self, EnvelopeError};
use crate::remote_adapter::keys::{actor_key, node_key};
use crate::remote_adapter::query_execution::LocalDelivery;
use crate::remote_adapter::test_pool::{pooled, steps};
use crate::testing::{SimulatedMeshIdentity, SimulatedProofError};
use crate::{
    ActorFailureAssessment, ActorNotificationReceipts, App, ExternalActor, MailAddr,
    MailboxCapacity, RetirementAssessment, RunningApp, ShutdownReport, TrySendError,
    WorkerPreparationSource, WorkerPreparationStart,
};

const ADMIN_CALLER: &str = "DGFkbWluAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const ROUTER_AID: &str = "EHJvdXRlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const SIBLING_PROTOCOL: &str = "SiblingCounter";
const TARGET_LIFECYCLE_PROTOCOL: &str = "TargetLifecycle";
const PRIVATE_LOCAL_TOKEN: &str = "PRIVATE_LOCAL_PANIC_TOKEN";
const SHORT_WAIT: Duration = Duration::from_millis(250);

// ---------------------------------------------------------------------------
// R02: Fixed wire vectors, unknown fields/version, QueryKey rules,
//      whitespace/reordered alternatives with fresh proof, altered-byte proof
//      rejection with zero replay reservation.
// ---------------------------------------------------------------------------

fn r02_assert_fixed_vector(expected: &RequestBinding, canonical: &[u8]) {
    // Literal JSON wire vector pinning every WireBinding JSON field name against rename.
    let fixed_vector = format!(
        concat!(
            r#"{{"bombay":{{"version":1,"deployment":"{deployment}","caller":"{caller}","#,
            r#""caller_runtime":"{caller_rt}","tenant":"{tenant}","controller":"{controller}","#,
            r#""actor":"{actor}","protocol":"{protocol}","operation":"{operation}","#,
            r#""permission":"send","host":"{host}","host_runtime":"{host_rt}","#,
            r#""actor_generation":0,"sequence":0,"grant_issuer":"{issuer}","#,
            r#""authority_revision":0}},"arguments":[3]}}"#,
        ),
        deployment = expected.deployment.as_str(),
        caller = expected.caller.principal.to_qb64(),
        caller_rt = expected.caller.runtime.as_str(),
        tenant = expected.scope.tenant.as_str(),
        controller = expected.scope.actor.controller.to_qb64(),
        actor = expected.scope.actor.name.as_str(),
        protocol = expected.scope.protocol.as_str(),
        operation = expected.scope.operation.name.as_str(),
        host = expected.target.node.to_qb64(),
        host_rt = expected.target.runtime.as_str(),
        issuer = expected.grant_issuer.to_qb64(),
    );
    assert_eq!(canonical, fixed_vector.as_bytes());
    assert_eq!(request_binding(fixed_vector.as_bytes()).unwrap(), *expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r02_wire_binding_vectors_whitespace_altered_bytes_and_wildcards() {
    timeout(BOUND, async {
        let meshes = Meshes::open(|identity| identity).await;
        let expected = meshes.binding(NODE, "increment");
        let canonical = envelope::encode_request(&expected, &(3_u64,)).unwrap();
        r02_assert_fixed_vector(&expected, &canonical);

        // Unknown field inside `bombay` rejected.
        let mut with_unknown_inner: Value = serde_json::from_slice(&canonical).unwrap();
        with_unknown_inner["bombay"]
            .as_object_mut()
            .unwrap()
            .insert("unknown_inner".to_owned(), Value::from(1_u64));
        let unknown_inner_bytes = serde_json::to_vec(&with_unknown_inner).unwrap();
        let unknown_inner_sealed = meshes
            .caller
            .seal(unknown_inner_bytes, ProofSubject::Request(&expected))
            .await
            .unwrap();
        let refused = meshes.admitted(&unknown_inner_sealed).await;
        assert!(
            matches!(
                refused,
                Err(InboundRefusal::Envelope(EnvelopeError::Malformed(_)))
            ),
            "unknown inner bombay field must fail malformed: {refused:?}"
        );

        // Unknown field in outer envelope rejected.
        let mut with_unknown_outer: Value = serde_json::from_slice(&canonical).unwrap();
        with_unknown_outer
            .as_object_mut()
            .unwrap()
            .insert("outer_extra".to_owned(), Value::from(true));
        let unknown_outer_bytes = serde_json::to_vec(&with_unknown_outer).unwrap();
        let unknown_outer_sealed = meshes
            .caller
            .seal(unknown_outer_bytes, ProofSubject::Request(&expected))
            .await
            .unwrap();
        let refused = meshes.admitted(&unknown_outer_sealed).await;
        assert!(
            matches!(
                refused,
                Err(InboundRefusal::Envelope(EnvelopeError::Malformed(_)))
            ),
            "unknown outer field must fail malformed: {refused:?}"
        );

        // Unsupported version rejected with exact Version { found: 2 }.
        let mut wrong_version: Value = serde_json::from_slice(&canonical).unwrap();
        wrong_version["bombay"]["version"] = Value::from(2_u64);
        let wrong_version_bytes = serde_json::to_vec(&wrong_version).unwrap();
        let wrong_version_sealed = meshes
            .caller
            .seal(wrong_version_bytes, ProofSubject::Request(&expected))
            .await
            .unwrap();
        let refused = meshes.admitted(&wrong_version_sealed).await;
        assert!(
            matches!(
                refused,
                Err(InboundRefusal::Envelope(EnvelopeError::Version {
                    found: 2
                }))
            ),
            "version 2 must fail Version {{ found: 2 }}: {refused:?}"
        );

        // Non-canonical / malformed proofs (empty, truncated, flipped byte).
        let canonical_sealed = meshes
            .caller
            .seal(canonical.clone(), ProofSubject::Request(&expected))
            .await
            .unwrap();
        let truncated = &canonical_sealed.proof[..canonical_sealed.proof.len() / 2];
        let mut flipped = canonical_sealed.proof.to_vec();
        let first_byte = flipped.first_mut().unwrap();
        *first_byte = if *first_byte == b'a' { b'b' } else { b'a' };

        for (label, bad_proof) in [
            ("empty", &[][..]),
            ("truncated", truncated),
            ("flipped", &flipped[..]),
        ] {
            let unverified = meshes
                .host
                .admit(
                    &canonical_sealed.protected,
                    bad_proof,
                    &protocol(),
                    counter_permission,
                )
                .await;
            assert!(
                matches!(unverified, Err(InboundRefusal::Unverified(_))),
                "{label} proof must be rejected unverified: {unverified:?}"
            );
        }

        // Wildcard, traversal, empty-segment, and reserved-character QueryKey rules.
        let key_cases = [
            ("bombay/v1/dep/*", key::Error::Wildcard),
            ("bombay/v1/../escape", key::Error::TraversalSegment),
            ("bombay/v1/./here", key::Error::TraversalSegment),
            ("bombay/v1//empty", key::Error::EmptySegment),
            ("bombay/@admin/node", key::Error::ReservedCharacter),
            ("bombay/v1/dep/$var", key::Error::ReservedCharacter),
            ("bombay/v1/dep/q?a=1", key::Error::ReservedCharacter),
            ("bombay/v1/dep/frag#1", key::Error::ReservedCharacter),
            ("bombay/v1/dep/bell\x07", key::Error::ReservedCharacter),
        ];
        for (raw, expected_err) in key_cases {
            let err = QueryKey::try_from(raw).unwrap_err();
            assert_eq!(err, expected_err, "raw key {raw:?}");
        }

        // Build a valid JSON alternative with different key order and extra whitespace.
        let parsed: Value = serde_json::from_slice(&canonical).unwrap();
        let mut reordered_outer = Map::new();
        reordered_outer.insert("arguments".to_owned(), parsed["arguments"].clone());
        let mut reordered_bombay = Map::new();
        for (key, value) in parsed["bombay"].as_object().unwrap().iter().rev() {
            reordered_bombay.insert(key.clone(), value.clone());
        }
        reordered_outer.insert("bombay".to_owned(), Value::Object(reordered_bombay));
        let pretty_reordered = serde_json::to_vec_pretty(&Value::Object(reordered_outer)).unwrap();
        assert_ne!(pretty_reordered, canonical);
        assert_eq!(request_binding(&pretty_reordered).unwrap(), expected);

        // Altering whitespace/bytes while keeping the original proof fails Unverified
        // and reserves ZERO replay state.
        let altered_whitespace = meshes
            .host
            .admit(
                &pretty_reordered,
                &canonical_sealed.proof,
                &protocol(),
                counter_permission,
            )
            .await;
        assert!(
            matches!(altered_whitespace, Err(InboundRefusal::Unverified(_))),
            "reordered whitespace with original proof must fail unverified: {altered_whitespace:?}"
        );

        let mut altered_arg = canonical.clone();
        let arg_pos = altered_arg
            .iter()
            .rposition(|&byte| byte == b'3')
            .expect("argument byte 3 present");
        altered_arg[arg_pos] = b'4';
        let altered_arg_res = meshes
            .host
            .admit(
                &altered_arg,
                &canonical_sealed.proof,
                &protocol(),
                counter_permission,
            )
            .await;
        assert!(
            matches!(altered_arg_res, Err(InboundRefusal::Unverified(_))),
            "altered argument byte with original proof must fail unverified: {altered_arg_res:?}"
        );

        // Fresh exact-byte proof over the reordered/whitespace JSON admits cleanly.
        let fresh_reordered = meshes
            .caller
            .seal(pretty_reordered, ProofSubject::Request(&expected))
            .await
            .unwrap();
        let admitted = meshes.admitted(&fresh_reordered).await;
        let Ok(Admission::Call { binding, call, .. }) = admitted else {
            panic!("valid whitespace/reordered JSON with fresh proof must admit: {admitted:?}");
        };
        assert_eq!(binding, expected);
        assert_eq!(call.arguments::<(u64,)>().unwrap(), (3,));

        // Replaying either representation on the same sequence is rejected as Replayed.
        let replayed_alt = meshes.admitted(&fresh_reordered).await;
        assert!(
            matches!(
                replayed_alt,
                Err(InboundRefusal::Replay(ReplayRefusal::Replayed))
            ),
            "{replayed_alt:?}"
        );
        let replayed_orig = meshes.admitted(&canonical_sealed).await;
        assert!(
            matches!(
                replayed_orig,
                Err(InboundRefusal::Replay(ReplayRefusal::Replayed))
            ),
            "{replayed_orig:?}"
        );

        meshes.close().await;
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R03: Volatile restart retains stable ScopedActorId while advancing
//      RuntimeSessionId and fencing delayed old-runtime / wrong-generation calls.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r03_volatile_restart_fences_delayed_old_runtime_and_generation_requests() {
    timeout(BOUND, async {
        let meshes = Meshes::open(|identity| identity).await;
        let r1_runtime = meshes.host.runtime.clone();
        let r1_binding = meshes.binding(NODE, "increment");
        let r1_sealed = meshes.sealed(&r1_binding).await;

        // Close generation-1 host runtime and boot fresh runtime on the exact same NodeAid.
        meshes.host.close().await.unwrap();
        let host_r2 = open(NODE, listening(), |double| double).await;
        assert_ne!(host_r2.runtime, r1_runtime);

        // Delayed R1 request against R2 fails Misrouted with zero admission.
        let delayed = host_r2
            .admit(
                &r1_sealed.protected,
                &r1_sealed.proof,
                &protocol(),
                counter_permission,
            )
            .await;
        assert!(
            matches!(delayed, Err(InboundRefusal::Misrouted)),
            "delayed R1 request must fail Misrouted on R2: {delayed:?}"
        );

        let meshes_r2 = Meshes {
            host: host_r2,
            caller: meshes.caller,
        };

        // Wrong actor generation against R2 fails Misrouted.
        let mut bad_gen = meshes_r2.binding(NODE, "increment");
        bad_gen.target.generation = 1;
        let bad_gen_sealed = meshes_r2.sealed(&bad_gen).await;
        let bad_gen_res = meshes_r2.admitted(&bad_gen_sealed).await;
        assert!(
            matches!(bad_gen_res, Err(InboundRefusal::Misrouted)),
            "generation 1 must fail Misrouted: {bad_gen_res:?}"
        );

        // Fresh R2 request with stable ScopedActorId admits cleanly.
        let fresh_binding = meshes_r2.binding(NODE, "increment");
        assert_eq!(fresh_binding.scope.actor, r1_binding.scope.actor);
        assert_eq!(fresh_binding.target.runtime, meshes_r2.host.runtime);
        let fresh_sealed = meshes_r2.sealed(&fresh_binding).await;
        let admitted = meshes_r2.admitted(&fresh_sealed).await;
        assert!(
            matches!(admitted, Ok(Admission::Call { .. })),
            "fresh R2 request must admit: {admitted:?}"
        );

        meshes_r2.close().await;
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R04: Exhaustive 18-variant correlation-field substitution falsifiers against
//      both real verify_reply_sample and isolated envelope::decode_reply
//      (VerifyBypassDouble), plus concurrent overlapping reply isolation and
//      single-settlement proof.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CorrelationField {
    CallerPrincipal,
    CallerRuntime,
    Deployment,
    Tenant,
    ActorController,
    ActorName,
    Protocol,
    OperationName,
    OperationPermission,
    TargetNode,
    TargetRuntime,
    TargetGeneration,
    Sequence,
    GrantIssuer,
    AuthorityRevision,
    ForwardingPresence,
    ForwardingGateway,
    ForwardingRuntime,
}

impl CorrelationField {
    const DIRECT: [Self; 16] = [
        Self::CallerPrincipal,
        Self::CallerRuntime,
        Self::Deployment,
        Self::Tenant,
        Self::ActorController,
        Self::ActorName,
        Self::Protocol,
        Self::OperationName,
        Self::OperationPermission,
        Self::TargetNode,
        Self::TargetRuntime,
        Self::TargetGeneration,
        Self::Sequence,
        Self::GrantIssuer,
        Self::AuthorityRevision,
        Self::ForwardingPresence,
    ];

    const FORWARDED: [Self; 2] = [Self::ForwardingGateway, Self::ForwardingRuntime];

    fn substitute(self, original: &RequestBinding) -> RequestBinding {
        let mut mutated = original.clone();
        match self {
            Self::CallerPrincipal => {
                mutated.caller.principal = OTHER.parse().unwrap();
            }
            Self::CallerRuntime => {
                mutated.caller.runtime = runtime("substituted-caller-runtime");
            }
            Self::Deployment => {
                mutated.deployment = DeploymentId::try_from(Box::<str>::from("other-dep")).unwrap();
            }
            Self::Tenant => {
                mutated.scope.tenant =
                    TenantId::try_from(Box::<str>::from("other-tenant")).unwrap();
            }
            Self::ActorController => {
                mutated.scope.actor.controller = OTHER.parse().unwrap();
            }
            Self::ActorName => {
                mutated.scope.actor.name =
                    ActorName::try_from(Box::<str>::from("OtherActor")).unwrap();
            }
            Self::Protocol => {
                mutated.scope.protocol =
                    ProtocolName::try_from(Box::<str>::from("OtherProto")).unwrap();
            }
            Self::OperationName => {
                mutated.scope.operation.name =
                    OperationName::try_from(Box::<str>::from("value")).unwrap();
            }
            Self::OperationPermission => {
                mutated.scope.operation.permission = OperationPermission::Stop;
            }
            Self::TargetNode => {
                mutated.target.node = OTHER.parse().unwrap();
            }
            Self::TargetRuntime => {
                mutated.target.runtime = runtime("substituted-target-runtime");
            }
            Self::TargetGeneration => {
                mutated.target.generation = original.target.generation.saturating_add(1);
            }
            Self::Sequence => {
                mutated.sequence = original.sequence.saturating_add(1);
            }
            Self::GrantIssuer => {
                mutated.grant_issuer = ROOT_ISSUER.parse().unwrap();
            }
            Self::AuthorityRevision => {
                mutated.authority_revision = original.authority_revision.saturating_add(1);
            }
            Self::ForwardingPresence => {
                mutated.forwarding = match original.forwarding {
                    None => Some(ForwardingProvenance::single_hop(
                        GATEWAY.parse().unwrap(),
                        runtime("substituted-gateway-runtime"),
                    )),
                    Some(_) => None,
                };
            }
            Self::ForwardingGateway => {
                let original_hop = original
                    .forwarding
                    .as_ref()
                    .expect("forwarded binding has hop")
                    .last_hop();
                mutated.forwarding = Some(ForwardingProvenance::single_hop(
                    OTHER_GATEWAY.parse().unwrap(),
                    original_hop.runtime.clone(),
                ));
            }
            Self::ForwardingRuntime => {
                let original_hop = original
                    .forwarding
                    .as_ref()
                    .expect("forwarded binding has hop")
                    .last_hop();
                mutated.forwarding = Some(ForwardingProvenance::single_hop(
                    original_hop.gateway.clone(),
                    runtime("substituted-gateway-runtime"),
                ));
            }
        }
        assert_ne!(
            mutated, *original,
            "substitution {self:?} must alter the RequestBinding"
        );
        mutated
    }
}

/// Identity double whose `verify()` accepts reply claims against `expected.request`
/// so `verify_reply_sample` succeeds and `envelope::decode_reply` is tested in isolation.
struct VerifyBypassDouble {
    inner: SimulatedMeshIdentity,
}

impl MeshIdentity for VerifyBypassDouble {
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
        match input.context {
            VerificationContext::Expected(expected) => match expected {
                ProofSubject::Reply(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Reply(request.clone()),
                })),
                ProofSubject::Denial(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Denial(request.clone()),
                })),
                ProofSubject::Forward(request) => Ok(Arc::new(EvidenceClaims {
                    epoch: VerificationEpoch(0),
                    expires_at: AuthorityTime(u64::MAX),
                    proof: ProofEvidence::Forward(request.clone()),
                })),
                ProofSubject::Request(_)
                | ProofSubject::NodeAdvertisement(_)
                | ProofSubject::AdvertisementWithdrawal(_)
                | ProofSubject::TopicPublication(_) => self.inner.verify(input).await,
            },
            VerificationContext::InboundRequest { .. }
            | VerificationContext::InboundAdvertisement { .. }
            | VerificationContext::InboundWithdrawal { .. }
            | VerificationContext::InboundTopicPublication { .. } => self.inner.verify(input).await,
        }
    }
}

/// Identity wrapper that counts reply verification invocations to prove single settlement.
struct CountingVerifyIdentity {
    inner: SimulatedMeshIdentity,
    reply_verifications: Arc<AtomicUsize>,
}

impl MeshIdentity for CountingVerifyIdentity {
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
        if matches!(
            input.context,
            VerificationContext::Expected(ProofSubject::Reply(_))
        ) {
            self.reply_verifications.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.verify(input).await
    }
}

fn assert_substituted_outcomes(
    field: CorrelationField,
    honest: &Result<u64, RemoteCallError>,
    bypass: &Result<u64, RemoteCallError>,
) {
    assert!(
        matches!(
            honest,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_)))
        ),
        "honest {field:?}: expected Uncertain(Unverified), got {honest:?}"
    );
    assert!(
        matches!(
            bypass,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::Envelope(
                EnvelopeError::Binding
            )))
        ),
        "bypass {field:?}: expected Uncertain(Envelope(Binding)), got {bypass:?}"
    );
}

async fn open_bypass_caller(address: String) -> Arc<Mesh<VerifyBypassDouble>> {
    Arc::new(
        Mesh::open(
            VerifyBypassDouble {
                inner: SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    connecting_to(address),
                    7,
                ),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    )
}

async fn reply_substituted(host: &Node, query: &zenoh::query::Query, field: CorrelationField) {
    let original = request_binding(&query.payload().unwrap().to_bytes()).unwrap();
    let mutated = field.substitute(&original);
    let reply_bytes = envelope::encode_reply(&mutated, &Value::from(42_u64)).unwrap();
    let sealed = host
        .seal(reply_bytes, ProofSubject::Reply(&mutated))
        .await
        .unwrap();
    query
        .reply(query.key_expr().clone(), sealed.protected)
        .attachment(sealed.proof.into_vec())
        .await
        .unwrap();
}

async fn r04_await_direct_routes(
    honest_caller: &Node,
    bypass_caller: &Arc<Mesh<VerifyBypassDouble>>,
    node_disc: &str,
    route: &str,
) {
    for caller in [
        honest_caller.session.native(),
        bypass_caller.session.native(),
    ] {
        await_route_ready(caller, node_disc).await;
        await_route_ready(caller, route).await;
    }
}

async fn r04_direct_field_substitutions() {
    let host = open(NODE, listening(), |double| double).await;
    let host_addr = bound_locator(&host).await;
    let honest_caller = open(CALLER, connecting_to(host_addr.clone()), |double| double).await;
    let bypass_caller = open_bypass_caller(host_addr).await;
    let route = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
    let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let queryable = host
        .session
        .native()
        .declare_queryable(route.clone())
        .await
        .unwrap();
    let _signed = publish_counter_discovery(&host, ForwardingSupport::Disabled).await;
    r04_await_direct_routes(&honest_caller, &bypass_caller, &node_disc, &route).await;

    let responder_host = Arc::clone(&host);
    let responder = tokio::spawn(async move {
        for field in CorrelationField::DIRECT {
            for _ in 0..2 {
                let query = queryable.recv_async().await.unwrap();
                reply_substituted(&responder_host, &query, field).await;
            }
        }
    });

    let honest_ref = RemoteCaller::new(pooled(&honest_caller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(Duration::from_secs(2));
    let bypass_ref = RemoteCaller::new(pooled(&bypass_caller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(Duration::from_secs(2));
    for field in CorrelationField::DIRECT {
        let honest = honest_ref.call::<_, u64>("increment", (1_u64,)).await;
        let bypass = bypass_ref.call::<_, u64>("increment", (1_u64,)).await;
        assert_substituted_outcomes(field, &honest, &bypass);
    }
    responder.await.unwrap();
    honest_caller.close().await.unwrap();
    bypass_caller.close().await.unwrap();
    host.close().await.unwrap();
}

struct ForwardedResponders {
    discover: tokio::task::JoinHandle<()>,
    forward: tokio::task::JoinHandle<()>,
}

fn spawn_forwarded_substitution_responders(
    gw_host: &Node,
    discover_q: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
    forward_q: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
) -> ForwardedResponders {
    let gw_runtime = gw_host.runtime.clone();
    let discover = tokio::spawn(async move {
        let gw_signed = sign_advertisement_for(
            &GATEWAY.parse().unwrap(),
            &gw_runtime,
            ForwardingSupport::Enabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        )
        .await;
        let tgt_signed = sign_advertisement_for(
            &NODE.parse().unwrap(),
            &runtime("fwd-target-rt"),
            ForwardingSupport::Disabled,
            AdvertisementVersion {
                epoch: DiscoveryEpoch::Volatile,
                sequence: 0,
            },
        )
        .await;
        let encoded = encode_gateway_discovery_bundle(&gw_signed, &tgt_signed).unwrap();
        for _ in 0..CorrelationField::FORWARDED.len().checked_mul(2).unwrap() {
            let query = discover_q.recv_async().await.unwrap();
            query
                .reply(query.key_expr().clone(), encoded.clone())
                .await
                .unwrap();
        }
    });
    let fwd_responder_host = Arc::clone(gw_host);
    let forward = tokio::spawn(async move {
        for field in CorrelationField::FORWARDED {
            for _ in 0..2 {
                let query = forward_q.recv_async().await.unwrap();
                reply_substituted(&fwd_responder_host, &query, field).await;
            }
        }
    });
    ForwardedResponders { discover, forward }
}

async fn r04_await_gateway_routes(
    fwd_honest: &Node,
    fwd_bypass: &Arc<Mesh<VerifyBypassDouble>>,
    discover_key: &str,
    forward_key: &str,
) {
    for caller in [fwd_honest.session.native(), fwd_bypass.session.native()] {
        await_route_ready(caller, discover_key).await;
        await_route_ready(caller, forward_key).await;
    }
}

async fn r04_exercise_forwarded_fields(
    fwd_honest: &Node,
    fwd_bypass: &Arc<Mesh<VerifyBypassDouble>>,
) {
    let fwd_honest_ref = RemoteCaller::new(pooled(fwd_honest), NODE.parse().unwrap(), PROTOCOL)
        .via(GATEWAY.parse().unwrap())
        .with_timeout(Duration::from_secs(2));
    let fwd_bypass_ref = RemoteCaller::new(pooled(fwd_bypass), NODE.parse().unwrap(), PROTOCOL)
        .via(GATEWAY.parse().unwrap())
        .with_timeout(Duration::from_secs(2));
    for field in CorrelationField::FORWARDED {
        let honest = fwd_honest_ref.call::<_, u64>("increment", (1_u64,)).await;
        let bypass = fwd_bypass_ref.call::<_, u64>("increment", (1_u64,)).await;
        assert_substituted_outcomes(field, &honest, &bypass);
    }
}

async fn r04_forwarded_field_substitutions() {
    let gw_host = open(GATEWAY, listening(), |double| double).await;
    let gw_addr = bound_locator(&gw_host).await;
    let fwd_honest = open(CALLER, connecting_to(gw_addr.clone()), |double| double).await;
    let fwd_bypass = open_bypass_caller(gw_addr).await;
    let discover_key = String::from(gateway_discover_key(&GATEWAY.parse().unwrap()).unwrap());
    let forward_key = String::from(gateway_forward_key(&GATEWAY.parse().unwrap()).unwrap());
    let discover_q = gw_host
        .session
        .native()
        .declare_queryable(discover_key.clone())
        .await
        .unwrap();
    let forward_q = gw_host
        .session
        .native()
        .declare_queryable(forward_key.clone())
        .await
        .unwrap();
    r04_await_gateway_routes(&fwd_honest, &fwd_bypass, &discover_key, &forward_key).await;

    let responders = spawn_forwarded_substitution_responders(&gw_host, discover_q, forward_q);
    r04_exercise_forwarded_fields(&fwd_honest, &fwd_bypass).await;
    responders.discover.await.unwrap();
    responders.forward.await.unwrap();
    fwd_honest.close().await.unwrap();
    fwd_bypass.close().await.unwrap();
    gw_host.close().await.unwrap();
}

async fn send_overlapping_replies(
    responder_node: &Node,
    overlap_q: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
) {
    let first = overlap_q.recv_async().await.unwrap();
    let second = overlap_q.recv_async().await.unwrap();
    let first_req = envelope::decode_request(&first.payload().unwrap().to_bytes()).unwrap();
    let second_req = envelope::decode_request(&second.payload().unwrap().to_bytes()).unwrap();
    let (q_a, b_a, q_b, b_b) = if first_req.arguments.as_json() == Some(&Value::from(vec![101_u64]))
    {
        (first, first_req.binding, second, second_req.binding)
    } else {
        (second, second_req.binding, first, first_req.binding)
    };
    let reply_a = responder_node
        .seal(
            envelope::encode_reply(&b_a, &Value::from(101_u64)).unwrap(),
            ProofSubject::Reply(&b_a),
        )
        .await
        .unwrap();
    let reply_a_dup = responder_node
        .seal(
            envelope::encode_reply(&b_a, &Value::from(999_u64)).unwrap(),
            ProofSubject::Reply(&b_a),
        )
        .await
        .unwrap();
    let reply_b = responder_node
        .seal(
            envelope::encode_reply(&b_b, &Value::from(202_u64)).unwrap(),
            ProofSubject::Reply(&b_b),
        )
        .await
        .unwrap();
    q_b.reply(q_b.key_expr().clone(), reply_a.protected.clone())
        .attachment(reply_a.proof.to_vec())
        .await
        .unwrap();
    q_b.reply(q_b.key_expr().clone(), reply_b.protected)
        .attachment(reply_b.proof.into_vec())
        .await
        .unwrap();
    q_a.reply(q_a.key_expr().clone(), reply_a.protected)
        .attachment(reply_a.proof.into_vec())
        .await
        .unwrap();
    drop(
        q_a.reply(q_a.key_expr().clone(), reply_a_dup.protected)
            .attachment(reply_a_dup.proof.into_vec())
            .await,
    );
}

async fn r04_overlapping_reply_isolation() {
    let overlap_host = open(NODE, listening(), |double| double).await;
    let overlap_addr = bound_locator(&overlap_host).await;
    let verifications = Arc::new(AtomicUsize::new(0));
    let overlap_caller = Arc::new(
        Mesh::open(
            CountingVerifyIdentity {
                inner: SimulatedMeshIdentity::new(
                    CALLER.parse().unwrap(),
                    deployment(),
                    connecting_to(overlap_addr),
                    7,
                ),
                reply_verifications: Arc::clone(&verifications),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let overlap_route = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
    let overlap_node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let overlap_q = overlap_host
        .session
        .native()
        .declare_queryable(overlap_route.clone())
        .await
        .unwrap();
    let _signed = publish_counter_discovery(&overlap_host, ForwardingSupport::Disabled).await;
    await_route_ready(overlap_caller.session.native(), &overlap_node_disc).await;
    await_route_ready(overlap_caller.session.native(), &overlap_route).await;

    let responder_node = Arc::clone(&overlap_host);
    let overlap_task = tokio::spawn(async move {
        send_overlapping_replies(&responder_node, overlap_q).await;
    });

    let caller_a = RemoteCaller::new(pooled(&overlap_caller), NODE.parse().unwrap(), PROTOCOL);
    let caller_b = caller_a.clone();
    let (res_a, res_b) = tokio::join!(
        caller_a.call::<_, u64>("increment", (101_u64,)),
        caller_b.call::<_, u64>("increment", (202_u64,))
    );
    assert_eq!(res_a.unwrap(), 101);
    assert_eq!(res_b.unwrap(), 202);
    overlap_task.await.unwrap();
    assert_eq!(verifications.load(Ordering::Relaxed), 3);

    overlap_caller.close().await.unwrap();
    overlap_host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r04_reply_settlement_rejects_every_substituted_correlation_field_and_isolates_overlap() {
    timeout(BOUND, async {
        r04_direct_field_substitutions().await;
        r04_forwarded_field_substitutions().await;
        r04_overlapping_reply_isolation().await;
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R06: Separate observation of transport retention, verified mailbox admission,
//      and actor processing completion + zero local panic/error text leak.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct StageGateToken;
type StageGateProtocol = MessageProtocol<MailAddr, StageGateToken>;

#[derive(Clone, Copy, Debug)]
struct StageCompleted(u64);
type StageCompletedProtocol = MessageProtocol<MailAddr, StageCompleted>;

struct StageGatedActor {
    gate: EstablishedRecipient<StageGateProtocol>,
    done: EstablishedRecipient<StageCompletedProtocol>,
}

#[bombay::actor(sends = {
    gate: Vec<EstablishedDelivery<StageGateProtocol>>,
    done: Vec<EstablishedDelivery<StageCompletedProtocol>>,
})]
impl StageGatedActor {
    fn receive(&mut self, amount: u64) -> BehaviorActed<Self> {
        Ok(Actions::cont()
            .send_gate(EstablishedDelivery::new(self.gate.clone(), StageGateToken))
            .send_done(EstablishedDelivery::new(
                self.done.clone(),
                StageCompleted(amount),
            )))
    }
}

#[derive(Debug)]
struct SecretLeakError;

impl fmt::Display for SecretLeakError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(PRIVATE_LOCAL_TOKEN)
    }
}

impl Error for SecretLeakError {}

struct SecretErrorResponder {
    calls: Arc<AtomicUsize>,
}

impl Responder for SecretErrorResponder {
    type Error = SecretLeakError;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        counter_permission(method)
    }

    fn respond(
        &self,
        _call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, SecretLeakError>> + Send + '_ {
        self.calls.fetch_add(1, Ordering::Release);
        core::future::ready(Err(SecretLeakError))
    }
}

struct PanickingRemoteActor {
    attempts: Arc<AtomicUsize>,
}

#[bombay::actor(remote)]
impl PanickingRemoteActor {
    fn fail(&mut self) -> u64 {
        let attempt = self.attempts.fetch_add(1, Ordering::Release) + 1;
        panic!("{PRIVATE_LOCAL_TOKEN} ({attempt})");
    }
}

struct StageCounts {
    retained: Arc<AtomicUsize>,
    admitted: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
}

impl StageCounts {
    fn snapshot(&self) -> [usize; 3] {
        [
            self.retained.load(Ordering::Acquire),
            self.admitted.load(Ordering::Acquire),
            self.completed.load(Ordering::Acquire),
        ]
    }
}

async fn assert_zero_leak_samples(
    replies: zenoh::handlers::FifoChannelHandler<zenoh::query::Reply>,
    label: &str,
) {
    let mut observed = 0_usize;
    while let Ok(reply) = replies.recv_async().await {
        observed = observed.saturating_add(1);
        if let Ok(sample) = reply.result() {
            let bytes = sample.payload().to_bytes();
            let text = String::from_utf8_lossy(&bytes);
            assert!(
                !text.contains(PRIVATE_LOCAL_TOKEN),
                "{label} leaked onto wire: {text}"
            );
        }
    }
    assert_eq!(observed, 0, "{label} must drop unanswered");
}

struct StageActorFixture {
    app: RunningApp,
    gate: ExternalActor<StageGateProtocol>,
    done: ExternalActor<StageCompletedProtocol>,
    actor_recipient: EstablishedRecipient<StageGatedActor>,
    prefilled: usize,
}

async fn r06_launch_stage_actor() -> StageActorFixture {
    let local_builder = App::begin()
        .mailbox_capacity(MailboxCapacity::new(1).unwrap())
        .open()
        .await
        .unwrap();
    let gate = local_builder.external::<StageGateProtocol>().unwrap();
    let gate_recipient = gate.recipient();
    let mut prefilled = 0_usize;
    while gate.try_send(&gate_recipient, StageGateToken).is_ok() {
        prefilled = prefilled.checked_add(1).unwrap();
    }
    assert!(matches!(
        gate.try_send(&gate_recipient, StageGateToken),
        Err(TrySendError::Full(_))
    ));
    let done = local_builder.external::<StageCompletedProtocol>().unwrap();
    let done_recipient = done.recipient();
    let mut app = local_builder.ready().await.unwrap();
    let stage_actor = app
        .launch(
            StageGatedActor {
                gate: gate_recipient,
                done: done_recipient,
            }
            .stop_on_shutdown(),
        )
        .await
        .unwrap();
    let actor_recipient = stage_actor.established_recipient();
    StageActorFixture {
        app,
        gate,
        done,
        actor_recipient,
        prefilled,
    }
}

async fn r06_drain_and_retire_stage(
    exposure: Exposure,
    mut gate: ExternalActor<StageGateProtocol>,
    prefilled: usize,
    app: RunningApp,
    counts: &StageCounts,
) {
    for _ in 0..=prefilled {
        let StageGateToken = gate.receive().await.unwrap().message;
    }
    exposure.withdraw().await.unwrap();
    assert_eq!(counts.snapshot(), [2, 1, 1]);
    let local_report = app.shutdown_with_report().await.unwrap();
    assert_eq!(
        local_report.actors()[0].retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        local_report.actors()[0].retirement().failures(),
        ActorFailureAssessment::NoFailuresFound
    );
}

async fn r06_assert_unverified_and_held_stages(
    meshes: &Meshes,
    route_str: &str,
    counts: &StageCounts,
    admitted_rx: oneshot::Receiver<()>,
) {
    // Stage 1 vs Stage 2 separation: an unverified query is retained by the
    // transport queue (retained = 1) but rejected before mailbox admission (admitted = 0).
    let unverified_binding = meshes.binding(NODE, "increment");
    let mut unverified_sealed = meshes.sealed(&unverified_binding).await;
    unverified_sealed.proof[0] ^= 0xff;
    let unverified_outcome =
        send_raw_sealed(&meshes.caller, route_str, &unverified_sealed, SHORT_WAIT).await;
    assert_eq!(unverified_outcome, RawReplyOutcome::NoReply);
    assert_eq!(counts.snapshot(), [1, 0, 0]);

    let caller_ref = RemoteCaller::new(pooled(&meshes.caller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(SHORT_WAIT);
    let call_task =
        tokio::spawn(async move { caller_ref.call::<_, u64>("increment", (1_u64,)).await });

    admitted_rx.await.unwrap();
    assert_eq!(counts.snapshot(), [2, 1, 0]);
    // Zenoh emits ReplyError("Timeout") when a live Query outlives the caller timeout,
    // which Mesh classifies as RemoteUncertainty::Transport (or NoReply if dropped first).
    let outcome = call_task.await.unwrap();
    assert!(
        matches!(
            outcome,
            Err(RemoteCallError::Uncertain(
                RemoteUncertainty::Transport | RemoteUncertainty::NoReply
            ))
        ),
        "held actor must yield Uncertain(Transport | NoReply): {outcome:?}"
    );
    assert_eq!(counts.snapshot(), [2, 1, 0]);
}

async fn r06_stage_separation() {
    let meshes = Meshes::linked(|double| double, |double| double).await;
    let counts = StageCounts {
        retained: Arc::new(AtomicUsize::new(0)),
        admitted: Arc::new(AtomicUsize::new(0)),
        completed: Arc::new(AtomicUsize::new(0)),
    };
    let (admitted_tx, admitted_rx) = oneshot::channel();
    let fixture = r06_launch_stage_actor().await;

    let route = actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap();
    let route_str = route.as_str().to_owned();
    let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let Retaining {
        queryable,
        mut queue,
    } = retaining(&meshes.host.session, route, RouteCompleteness::Incomplete)
        .await
        .unwrap();
    let _signed = publish_counter_discovery(&meshes.host, ForwardingSupport::Disabled).await;
    await_route_ready(meshes.caller.session.native(), &node_disc).await;
    await_route_ready(meshes.caller.session.native(), &route_str).await;

    let (stop_tx, mut stop_rx) = oneshot::channel();
    let host_clone = Arc::clone(&meshes.host);
    let retained_c = Arc::clone(&counts.retained);
    let admitted_c = Arc::clone(&counts.admitted);
    let completed_c = Arc::clone(&counts.completed);
    let ext_sender = fixture
        .app
        .external::<MessageProtocol<MailAddr, u64>>()
        .unwrap();
    let actor_recipient = fixture.actor_recipient;
    let mut done_ext = fixture.done;
    let serving = tokio::spawn(async move {
        let mut admitted_notice = Some(admitted_tx);
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                received = queue.recv() => {
                    let Some(retained) = received else { break };
                    retained_c.fetch_add(1, Ordering::Release);
                    let query = &retained.original;
                    let protected = query.payload().unwrap().to_bytes();
                    let proof = query.attachment().unwrap().to_bytes();
                    let Ok(Admission::Call { binding, .. }) = host_clone
                        .admit(&protected, &proof, &protocol(), counter_permission)
                        .await
                    else {
                        continue;
                    };
                    ext_sender.send(&actor_recipient, 1_u64).await.unwrap();
                    admitted_c.fetch_add(1, Ordering::Release);
                    if let Some(notice) = admitted_notice.take() {
                        let _sent = notice.send(());
                    }
                    let StageCompleted(out) = done_ext.receive().await.unwrap().message;
                    completed_c.fetch_add(1, Ordering::Release);
                    let reply = envelope::encode_reply(&binding, &Value::from(out)).unwrap();
                    let sealed = host_clone
                        .seal(reply, ProofSubject::Reply(&binding))
                        .await
                        .unwrap();
                    drop(
                        query
                            .reply(query.key_expr().clone(), sealed.protected)
                            .attachment(sealed.proof.into_vec())
                            .await,
                    );
                }
            }
        }
    });
    let exposure = Exposure::new(queryable, stop_tx, serving);

    r06_assert_unverified_and_held_stages(&meshes, &route_str, &counts, admitted_rx).await;

    r06_drain_and_retire_stage(
        exposure,
        fixture.gate,
        fixture.prefilled,
        fixture.app,
        &counts,
    )
    .await;
    meshes.close().await;
}

async fn assert_raw_secret_error_no_leak(err_meshes: &Meshes, err_route: &str) {
    let raw_binding = err_meshes.binding(NODE, "increment");
    let raw_sealed = err_meshes.sealed(&raw_binding).await;
    let raw_replies = err_meshes
        .caller
        .session
        .native()
        .get(err_route)
        .payload(raw_sealed.protected)
        .attachment(raw_sealed.proof.into_vec())
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .timeout(SHORT_WAIT)
        .await
        .unwrap();
    assert_zero_leak_samples(raw_replies, "private responder error").await;
}

async fn r06_responder_error_no_leak() {
    let err_meshes = Meshes::linked(|double| double, |double| double).await;
    let responder_calls = Arc::new(AtomicUsize::new(0));
    let err_exposure = err_meshes
        .host
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            SecretErrorResponder {
                calls: Arc::clone(&responder_calls),
            },
        )
        .await
        .unwrap();
    let err_route = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
    let err_node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let _signed = publish_counter_discovery(&err_meshes.host, ForwardingSupport::Disabled).await;
    await_route_ready(err_meshes.caller.session.native(), &err_node_disc).await;
    await_route_ready(err_meshes.caller.session.native(), &err_route).await;

    assert_raw_secret_error_no_leak(&err_meshes, &err_route).await;
    assert_eq!(responder_calls.load(Ordering::Acquire), 1);

    let caller_err = RemoteCaller::new(pooled(&err_meshes.caller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(SHORT_WAIT)
        .call::<_, u64>("increment", (1_u64,))
        .await;
    assert!(
        matches!(
            caller_err,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "{caller_err:?}"
    );
    assert_eq!(responder_calls.load(Ordering::Acquire), 2);
    err_exposure.withdraw().await.unwrap();
    err_meshes.close().await;
}

async fn r06_send_raw_panic_query(
    raw_caller: &Node,
    panic_caller_ref: &RemoteCaller,
    panic_route: &str,
) {
    let panic_host_runtime = steps(raw_caller, panic_caller_ref)
        .resolve_route(LocalDelivery::Preferred)
        .await
        .unwrap()
        .host_runtime;
    let panic_binding = steps(raw_caller, panic_caller_ref)
        .binding(
            "fail",
            OperationPermission::Send,
            ActorHost {
                node: NODE.parse().unwrap(),
                runtime: panic_host_runtime,
                generation: 0,
            },
            None,
        )
        .unwrap();
    let panic_sealed = raw_caller
        .seal(
            envelope::encode_request(&panic_binding, &()).unwrap(),
            ProofSubject::Request(&panic_binding),
        )
        .await
        .unwrap();
    let raw_panic_replies = raw_caller
        .session
        .native()
        .get(panic_route)
        .payload(panic_sealed.protected)
        .attachment(panic_sealed.proof.into_vec())
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .timeout(SHORT_WAIT)
        .await
        .unwrap();
    assert_zero_leak_samples(raw_panic_replies, "private actor panic").await;
}

async fn r06_panicking_actor_no_leak() {
    let reserved = reserve_listener();
    let addr = format!("localhost:{}", reserved.local_addr().unwrap().port());
    drop(reserved);
    let panic_attempts = Arc::new(AtomicUsize::new(0));
    let mut panic_app = App::begin()
        .test_identity(SimulatedMeshIdentity::new(
            NODE.parse().unwrap(),
            deployment(),
            Network::peer(Some(ConnectionEndpoints::new(vec![addr.clone()])), None),
            7,
        ))
        .open()
        .await
        .unwrap();
    panic_app
        .actor(
            PanickingRemoteActor {
                attempts: Arc::clone(&panic_attempts),
            }
            .expose(),
        )
        .await
        .unwrap();
    let panic_app = panic_app.ready().await.unwrap();
    let raw_caller = open(
        CALLER,
        Network::peer(None, Some(ConnectionEndpoints::new(vec![addr]))),
        |double| double,
    )
    .await;
    let panic_route =
        String::from(actor_key(&NODE.parse().unwrap(), "PanickingRemoteActor").unwrap());
    let panic_node_key = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    await_route_ready(raw_caller.session.native(), &panic_node_key).await;
    await_route_ready(raw_caller.session.native(), &panic_route).await;

    let panic_caller_ref = RemoteCaller::new(
        pooled(&raw_caller),
        NODE.parse().unwrap(),
        "PanickingRemoteActor",
    )
    .with_timeout(SHORT_WAIT);
    r06_send_raw_panic_query(&raw_caller, &panic_caller_ref, &panic_route).await;
    assert_eq!(panic_attempts.load(Ordering::Acquire), 1);

    let caller_after_panic = panic_caller_ref.call::<_, u64>("fail", ()).await;
    assert!(
        matches!(
            caller_after_panic,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "{caller_after_panic:?}"
    );
    raw_caller.close().await.unwrap();
    let panic_report = panic_app.shutdown_with_report().await.unwrap();
    assert_eq!(
        panic_report.actors()[0].retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r06_separate_transport_admission_processing_stages_and_no_local_error_leak() {
    timeout(BOUND, async {
        r06_stage_separation().await;
        r06_responder_error_no_leak().await;
        r06_panicking_actor_no_leak().await;
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R11: Authorized remote Stop waits for held target-owned activation work
//      and returns joined ShutdownReport while sibling exposed actor on the
//      same Mesh continues serving; Send-only / wrong-target / unauthorized
//      Stop attempts fail closed with zero effect.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HeldWorkerRole {
    Primary,
    Secondary,
}

enum HeldWorkerCommand {
    Stop,
}

struct HeldWorker;

#[bombay::actor]
impl HeldWorker {
    fn receive(&mut self, message: HeldWorkerCommand) -> BehaviorActed<Self> {
        match message {
            HeldWorkerCommand::Stop => Ok(Actions::stop()),
        }
    }
}

type ManagedHeldWorker = StopOnShutdown<HeldWorker>;

struct HeldActivationNotice {
    role: HeldWorkerRole,
    activated: mpsc::Sender<HeldWorkerRole>,
}

impl StartupPlan for HeldActivationNotice {
    type Ready = ();
    type Rejection = Never;

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn start(self) -> Result<Self::Ready, Self::Rejection> {
        self.activated
            .try_send(self.role)
            .expect("activation observer stays open");
        Ok(())
    }
}

struct HeldPreparationRelease {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
    permit: OwnedSemaphorePermit,
}

struct HeldWorkshop {
    prepared: Arc<Mutex<Vec<HeldWorkerRole>>>,
    activated: mpsc::Sender<HeldWorkerRole>,
    preparation: Option<HeldPreparationRelease>,
}

impl WorkerSource<HeldWorkerRole, ManagedHeldWorker, HeldActivationNotice> for HeldWorkshop {
    type WorkerRejection = Infallible;
    type SourceRejection = Never;
}

impl WorkerPreparationSource<HeldWorkerRole, ManagedHeldWorker, HeldActivationNotice>
    for HeldWorkshop
{
    async fn prepare_first(
        &mut self,
        role: &HeldWorkerRole,
    ) -> WorkerPreparationStart<ManagedHeldWorker, HeldActivationNotice, Infallible, Never> {
        if let Some(HeldPreparationRelease {
            reached,
            release,
            permit,
        }) = self.preparation.take()
        {
            reached.send(()).expect("test observes held preparation");
            release.await.expect("test releases held preparation");
            drop(permit);
        }
        self.prepared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(*role);
        WorkerPreparationStart::Submitted(WorkerSubmission::with_startup(
            HeldWorker.stop_on_shutdown(),
            HeldActivationNotice {
                role: *role,
                activated: self.activated.clone(),
            },
        ))
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "Defer trait-port work and owned inputs until the future is polled."
    )]
    async fn prepare_next(
        &mut self,
        role: &HeldWorkerRole,
    ) -> Result<WorkerSubmission<ManagedHeldWorker, HeldActivationNotice>, Infallible> {
        self.prepared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(*role);
        Ok(WorkerSubmission::with_startup(
            HeldWorker.stop_on_shutdown(),
            HeldActivationNotice {
                role: *role,
                activated: self.activated.clone(),
            },
        ))
    }
}

type HeldSupervisor = FixedSupervisor<
    HeldWorkerRole,
    ManagedHeldWorker,
    HeldActivationNotice,
    HeldWorkshop,
    Infallible,
    Infallible,
    ExactReplies,
    ExactReplies,
>;
type HeldCapability = MessageProtocol<MailAddr, CapabilityResult<HeldWorkerRole, HeldWorker>>;

/// Principal- and permission-aware host identity for `R11`.
struct StopPolicyIdentity {
    inner: SimulatedMeshIdentity,
    stop_callers: BTreeSet<PrincipalAid>,
}

impl MeshIdentity for StopPolicyIdentity {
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

    fn authorize_inbound(
        &self,
        _claims: &EvidenceClaims,
        request: &RequestBinding,
    ) -> Result<(), AuthorizationDenial> {
        if request.scope.operation.permission == OperationPermission::Stop
            && !self.stop_callers.contains(&request.caller.principal)
        {
            return Err(AuthorizationDenial::Forbidden);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum JoinedShutdownSummary {
    EstablishedNoFailures,
    EstablishedWithFailures,
    Unexpected,
}

fn summarize_report(report: &ShutdownReport) -> JoinedShutdownSummary {
    let [launched] = report.actors() else {
        return JoinedShutdownSummary::Unexpected;
    };
    if !matches!(
        launched.notifications(),
        ActorNotificationReceipts {
            termination: Ok(()),
            retirement: Ok(()),
        }
    ) {
        return JoinedShutdownSummary::Unexpected;
    }
    let retirement = launched.retirement();
    if retirement.retirement() != RetirementAssessment::Established {
        return JoinedShutdownSummary::Unexpected;
    }
    match retirement.failures() {
        ActorFailureAssessment::NoFailuresFound => JoinedShutdownSummary::EstablishedNoFailures,
        ActorFailureAssessment::FailuresFound => JoinedShutdownSummary::EstablishedWithFailures,
        ActorFailureAssessment::Incomplete => JoinedShutdownSummary::Unexpected,
    }
}

struct TargetLifecycleResponder {
    increments: Arc<AtomicUsize>,
    app: Mutex<Option<RunningApp>>,
}

impl Responder for TargetLifecycleResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        match method {
            "increment" => Some(OperationPermission::Send),
            "stop" => Some(OperationPermission::Stop),
            _ => None,
        }
    }

    async fn respond(&self, call: InboundCall) -> Result<CallOutput, Infallible> {
        match call.method() {
            "increment" => {
                let next = self.increments.fetch_add(1, Ordering::Relaxed) + 1;
                Ok(CallOutput::encode(&(next as u64)).unwrap())
            }
            "stop" => {
                let owned = self
                    .app
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
                    .expect("target app shuts down once");
                let report = owned.shutdown_with_report().await.unwrap();
                let summary = summarize_report(&report);
                Ok(CallOutput::encode(&summary).unwrap())
            }
            other => panic!("unexpected method {other}"),
        }
    }
}

struct SiblingIncrementResponder {
    total: Arc<AtomicUsize>,
}

impl Responder for SiblingIncrementResponder {
    type Error = Infallible;

    fn required_permission(&self, method: &str) -> Option<OperationPermission> {
        match method {
            "increment" => Some(OperationPermission::Send),
            _ => None,
        }
    }

    fn respond(
        &self,
        _call: InboundCall,
    ) -> impl Future<Output = Result<CallOutput, Infallible>> + Send + '_ {
        let next = self.total.fetch_add(1, Ordering::Relaxed) + 1;
        core::future::ready(Ok(CallOutput::encode(&(next as u64)).unwrap()))
    }
}

struct FailingLocalWorker;

#[bombay::actor]
impl FailingLocalWorker {
    fn receive(&mut self, _boom: ()) -> BehaviorActed<Self> {
        panic!("intentional local failure for R11 FailuresFound proof");
    }
}

struct HeldSupervisorFixture {
    app: RunningApp,
    root: ActorRef<<HeldSupervisor as Behavior>::Protocol>,
    prepared: Arc<Mutex<Vec<HeldWorkerRole>>>,
    resource: Arc<Semaphore>,
    release: oneshot::Sender<()>,
    activations: mpsc::Receiver<HeldWorkerRole>,
}

async fn r11_build_held_supervisor_app() -> HeldSupervisorFixture {
    let prepared = Arc::new(Mutex::new(Vec::new()));
    let resource = Arc::new(Semaphore::new(1));
    let permit = Arc::clone(&resource).try_acquire_owned().unwrap();
    let (reached_tx, reached_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let (activated_tx, mut activations) = mpsc::channel(4);
    let roles = OrderedRoles::new(HeldWorkerRole::Primary, [HeldWorkerRole::Secondary]).unwrap();
    let initial_activated = activated_tx.clone();
    let supervisor: HeldSupervisor = roster::new(
        move |role: &HeldWorkerRole| {
            WorkerSubmission::with_startup(
                HeldWorker.stop_on_shutdown(),
                HeldActivationNotice {
                    role: *role,
                    activated: initial_activated.clone(),
                },
            )
        },
        roles,
        roster::Config {
            startup: StartupLimit::new(2).unwrap(),
            recovery: Recovery::permanent(
                HeldWorkshop {
                    prepared: Arc::clone(&prepared),
                    activated: activated_tx,
                    preparation: Some(HeldPreparationRelease {
                        reached: reached_tx,
                        release: release_rx,
                        permit,
                    }),
                },
                RecoveryPolicy {
                    strategy: Strategy::OneForAll,
                    limit: RestartLimit::new(2, Duration::from_secs(30)),
                    delay: RestartRelease::immediate(),
                },
            ),
            failure: FailureReaction::StopSupervisor,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("supervisor builds"));

    let target_app = App::begin().open().await.unwrap();
    let mut target_app = target_app.ready().await.unwrap();
    let root = target_app
        .launch(supervisor.stop_on_shutdown())
        .await
        .unwrap();
    let first_role = activations.recv().await.unwrap();
    let second_role = activations.recv().await.unwrap();
    assert_ne!(first_role, second_role);

    let mut cap_caller: ExternalActor<HeldCapability> = target_app.external().unwrap();
    let supervisor_ref = root.established_recipient();
    let proxy = loop {
        cap_caller
            .send(
                &supervisor_ref,
                FixedCommand::capability(HeldWorkerRole::Primary, cap_caller.recipient()),
            )
            .await
            .unwrap();
        let cap_reply = cap_caller.receive().await.unwrap();
        if let CapabilityResult::Ready { proxy, .. } = cap_reply.message {
            break proxy;
        }
        sleep(Duration::from_millis(5)).await;
    };
    cap_caller
        .send(&proxy, HeldWorkerCommand::Stop)
        .await
        .unwrap();
    reached_rx.await.unwrap();
    assert_eq!(resource.available_permits(), 0);
    HeldSupervisorFixture {
        app: target_app,
        root,
        prepared,
        resource,
        release: release_tx,
        activations,
    }
}

async fn r11_assert_whitebox_misrouted(
    host: &Arc<Mesh<StopPolicyIdentity>>,
    admin_caller: &Node,
    protocol_str: &'static str,
    permission: OperationPermission,
    policy: fn(&str) -> Option<OperationPermission>,
) {
    let proto_name = ProtocolName::try_from(Box::<str>::from(protocol_str)).unwrap();
    let binding = steps(
        admin_caller,
        &RemoteCaller::new(pooled(admin_caller), NODE.parse().unwrap(), protocol_str),
    )
    .binding(
        "stop",
        permission,
        ActorHost {
            node: NODE.parse().unwrap(),
            runtime: host.runtime.clone(),
            generation: 0,
        },
        None,
    )
    .unwrap();
    let sealed = admin_caller
        .seal(
            envelope::encode_request(&binding, &()).unwrap(),
            ProofSubject::Request(&binding),
        )
        .await
        .unwrap();
    let outcome = host
        .admit(&sealed.protected, &sealed.proof, &proto_name, policy)
        .await;
    assert!(
        matches!(outcome, Err(InboundRefusal::Misrouted)),
        "{protocol_str}/{permission:?} must fail Misrouted: {outcome:?}"
    );
}

async fn r11_assert_stop_misrouted_and_denied(
    host: &Arc<Mesh<StopPolicyIdentity>>,
    admin_caller: &Node,
    unauthorized_caller: &Node,
) {
    r11_assert_whitebox_misrouted(
        host,
        admin_caller,
        TARGET_LIFECYCLE_PROTOCOL,
        OperationPermission::Send,
        |method| match method {
            "increment" => Some(OperationPermission::Send),
            "stop" => Some(OperationPermission::Stop),
            _ => None,
        },
    )
    .await;
    r11_assert_whitebox_misrouted(
        host,
        admin_caller,
        SIBLING_PROTOCOL,
        OperationPermission::Stop,
        |method| match method {
            "increment" => Some(OperationPermission::Send),
            _ => None,
        },
    )
    .await;

    for (proto, perm) in [
        (TARGET_LIFECYCLE_PROTOCOL, OperationPermission::Send),
        (SIBLING_PROTOCOL, OperationPermission::Stop),
    ] {
        let outcome = RemoteCaller::new(pooled(admin_caller), NODE.parse().unwrap(), proto)
            .with_timeout(SHORT_WAIT)
            .call_with_permission::<_, JoinedShutdownSummary>("stop", perm, ())
            .await;
        assert!(
            matches!(
                outcome,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
            ),
            "wire {proto}/{perm:?} must fail closed Uncertain(NoReply): {outcome:?}"
        );
    }

    let denied_stop = RemoteCaller::new(
        pooled(unauthorized_caller),
        NODE.parse().unwrap(),
        TARGET_LIFECYCLE_PROTOCOL,
    )
    .call_with_permission::<_, JoinedShutdownSummary>("stop", OperationPermission::Stop, ())
    .await;
    assert!(
        matches!(
            denied_stop,
            Err(RemoteCallError::Denied(AuthorizationDenial::Forbidden))
        ),
        "unauthorized Stop must return Denied(Forbidden): {denied_stop:?}"
    );
}

async fn r11_assert_failing_actor_stop(
    host: &Arc<Mesh<StopPolicyIdentity>>,
    admin_caller: &Node,
    target_key: &str,
    target_increments: &Arc<AtomicUsize>,
) {
    let failing_app = App::begin().open().await.unwrap();
    let mut failing_app = failing_app.ready().await.unwrap();
    let failing_actor = failing_app
        .launch(FailingLocalWorker.stop_on_shutdown())
        .await
        .unwrap();
    let failing_recipient = failing_actor.established_recipient();
    let trigger = failing_app
        .external::<MessageProtocol<MailAddr, ()>>()
        .unwrap();
    trigger.send(&failing_recipient, ()).await.unwrap();
    let exit = failing_actor.termination().await;
    assert!(
        exit.is_err(),
        "panicking actor must terminate with Crash: {exit:?}"
    );

    let failing_exposure = host
        .expose(
            TARGET_LIFECYCLE_PROTOCOL,
            ExposureReach::Cluster,
            TargetLifecycleResponder {
                increments: Arc::clone(target_increments),
                app: Mutex::new(Some(failing_app)),
            },
        )
        .await
        .unwrap();
    await_route_ready(admin_caller.session.native(), target_key).await;
    let failing_stop_outcome = RemoteCaller::new(
        pooled(admin_caller),
        NODE.parse().unwrap(),
        TARGET_LIFECYCLE_PROTOCOL,
    )
    .call_with_permission::<_, JoinedShutdownSummary>("stop", OperationPermission::Stop, ())
    .await
    .unwrap();
    assert_eq!(
        failing_stop_outcome,
        JoinedShutdownSummary::EstablishedWithFailures
    );
    failing_exposure.withdraw().await.unwrap();
}

async fn r11_open_stop_policy_host() -> (Arc<Mesh<StopPolicyIdentity>>, String) {
    let admin_principal: PrincipalAid = ADMIN_CALLER.parse().unwrap();
    let host = Arc::new(
        Mesh::open(
            StopPolicyIdentity {
                inner: SimulatedMeshIdentity::new(
                    NODE.parse().unwrap(),
                    deployment(),
                    listening(),
                    7,
                ),
                stop_callers: BTreeSet::from([admin_principal]),
            },
            DeploymentMode::ExplicitTest,
        )
        .await
        .unwrap(),
    );
    let _signed = publish_protocols_discovery(
        &host,
        &[TARGET_LIFECYCLE_PROTOCOL, SIBLING_PROTOCOL],
        ForwardingSupport::Disabled,
    )
    .await;
    let [locator]: [_; 1] = host
        .session
        .native()
        .info()
        .locators()
        .await
        .try_into()
        .unwrap();
    (host, locator.address().as_str().to_owned())
}

async fn r11_await_policy_routes(unauthorized_caller: &Node, admin_caller: &Node) -> String {
    let target_key =
        String::from(actor_key(&NODE.parse().unwrap(), TARGET_LIFECYCLE_PROTOCOL).unwrap());
    let sibling_key = String::from(actor_key(&NODE.parse().unwrap(), SIBLING_PROTOCOL).unwrap());
    let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    for caller_node in [unauthorized_caller, admin_caller] {
        await_route_ready(caller_node.session.native(), &node_disc).await;
        await_route_ready(caller_node.session.native(), &target_key).await;
        await_route_ready(caller_node.session.native(), &sibling_key).await;
    }
    target_key
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r11_authorized_remote_stop_waits_for_held_activation_while_sibling_progresses() {
    timeout(BOUND, async {
        let mut held = r11_build_held_supervisor_app().await;
        let (host, host_addr) = r11_open_stop_policy_host().await;

        let target_increments = Arc::new(AtomicUsize::new(0));
        let sibling_total = Arc::new(AtomicUsize::new(0));
        let target_exposure = host
            .expose(
                TARGET_LIFECYCLE_PROTOCOL,
                ExposureReach::Cluster,
                TargetLifecycleResponder {
                    increments: Arc::clone(&target_increments),
                    app: Mutex::new(Some(held.app)),
                },
            )
            .await
            .unwrap();
        let sibling_exposure = host
            .expose(
                SIBLING_PROTOCOL,
                ExposureReach::Cluster,
                SiblingIncrementResponder {
                    total: Arc::clone(&sibling_total),
                },
            )
            .await
            .unwrap();

        let unauthorized_caller =
            open(CALLER, connecting_to(host_addr.clone()), |double| double).await;
        let admin_caller = open(ADMIN_CALLER, connecting_to(host_addr), |double| double).await;
        let target_key = r11_await_policy_routes(&unauthorized_caller, &admin_caller).await;

        r11_assert_stop_misrouted_and_denied(&host, &admin_caller, &unauthorized_caller).await;
        assert_eq!(held.resource.available_permits(), 0);
        assert_eq!(sibling_total.load(Ordering::Relaxed), 0);

        let target_send_ref = RemoteCaller::new(
            pooled(&unauthorized_caller),
            NODE.parse().unwrap(),
            TARGET_LIFECYCLE_PROTOCOL,
        );
        let target_inc = target_send_ref
            .call::<_, u64>("increment", ())
            .await
            .unwrap();
        assert_eq!(target_inc, 1);
        assert_eq!(target_increments.load(Ordering::Relaxed), 1);

        let authorized_stop_ref = RemoteCaller::new(
            pooled(&admin_caller),
            NODE.parse().unwrap(),
            TARGET_LIFECYCLE_PROTOCOL,
        );
        let stop_task = tokio::spawn(async move {
            authorized_stop_ref
                .call_with_permission::<_, JoinedShutdownSummary>(
                    "stop",
                    OperationPermission::Stop,
                    (),
                )
                .await
        });
        // Control admission and supervisor actor termination occur while held
        // preparation work stays blocked on the semaphore permit.
        let root_exit = held.root.termination().await;
        assert_eq!(root_exit, Ok(Exit::Normal));
        assert!(!stop_task.is_finished());
        assert_eq!(held.resource.available_permits(), 0);

        let sibling_ref = RemoteCaller::new(
            pooled(&unauthorized_caller),
            NODE.parse().unwrap(),
            SIBLING_PROTOCOL,
        );
        for expected in 1_u64..=3 {
            let sibling_out = sibling_ref.call::<_, u64>("increment", ()).await.unwrap();
            assert_eq!(sibling_out, expected);
        }
        assert!(!stop_task.is_finished());

        held.release.send(()).unwrap();
        let stop_outcome = stop_task.await.unwrap().unwrap();
        assert_eq!(stop_outcome, JoinedShutdownSummary::EstablishedNoFailures);
        assert_eq!(held.resource.available_permits(), 1);
        assert_eq!(
            *held.prepared.lock().unwrap_or_else(PoisonError::into_inner),
            [HeldWorkerRole::Primary, HeldWorkerRole::Secondary]
        );
        assert_eq!(held.activations.try_recv(), Err(TryRecvError::Disconnected));
        assert_eq!(target_increments.load(Ordering::Relaxed), 1);

        target_exposure.withdraw().await.unwrap();
        sibling_exposure.withdraw().await.unwrap();
        await_route_withdrawn(admin_caller.session.native(), &target_key).await;
        r11_assert_failing_actor_stop(&host, &admin_caller, &target_key, &target_increments).await;

        admin_caller.close().await.unwrap();
        unauthorized_caller.close().await.unwrap();
        host.close().await.unwrap();
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R12: Replay window exact 64-slot eviction, same-seq mutated command,
//      raw captured-frame replay across intermediate Router restart,
//      retired caller-session retention, sender + receiver u64::MAX exhaustion,
//      and proof that Uncertain never auto-resends under a fresh sequence.
// ---------------------------------------------------------------------------

async fn open_router_with_retry(address: &str) -> Node {
    let mut attempt = 0_u8;
    loop {
        let network = Network::router(ConnectionEndpoints::new(vec![address.to_owned()]));
        let identity = Double {
            inner: SimulatedMeshIdentity::new(
                ROUTER_AID.parse().unwrap(),
                deployment(),
                network,
                7,
            ),
            limits: super::DEFAULT_MESH_WIRE_LIMITS,
            conduct: super::Conduct::Honest,
            principal_override: None,
            grant_issuer_override: None,
            authority_revision_override: 0,
        };
        match Mesh::open(identity, DeploymentMode::ExplicitTest).await {
            Ok(mesh) => return Arc::new(mesh),
            Err(error) => {
                attempt = attempt.saturating_add(1);
                assert!(
                    attempt < 20,
                    "router failed to rebind {address} after retries: {error}"
                );
                sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

fn assert_admit_ok(outcome: &Result<Admission, InboundRefusal<SimulatedProofError>>) {
    assert!(matches!(outcome, Ok(Admission::Call { .. })), "{outcome:?}");
}

fn assert_admit_replay(
    outcome: &Result<Admission, InboundRefusal<SimulatedProofError>>,
    expected: ReplayRefusal,
) {
    assert!(
        matches!(outcome, Err(InboundRefusal::Replay(actual)) if *actual == expected),
        "expected {expected:?}, got {outcome:?}"
    );
}

async fn admit_seq(
    meshes: &Meshes,
    base: &RequestBinding,
    sequence: u64,
) -> (
    super::super::Sealed,
    Result<Admission, InboundRefusal<SimulatedProofError>>,
) {
    let mut binding = base.clone();
    binding.sequence = sequence;
    let sealed = meshes.sealed(&binding).await;
    let outcome = meshes.admitted(&sealed).await;
    (sealed, outcome)
}

async fn r12_window_and_receiver_max() {
    let meshes = Meshes::open(|identity| identity).await;
    let seq0 = meshes.binding(NODE, "increment");
    assert_eq!(seq0.sequence, 0);
    let (seq0_sealed, ok0) = admit_seq(&meshes, &seq0, 0).await;
    assert_admit_ok(&ok0);

    let mut mutated_cmd = seq0.clone();
    mutated_cmd.scope.operation.name = OperationName::try_from(Box::<str>::from("value")).unwrap();
    let mutated_sealed = meshes
        .caller
        .seal(
            envelope::encode_request(&mutated_cmd, &(99_u64,)).unwrap(),
            ProofSubject::Request(&mutated_cmd),
        )
        .await
        .unwrap();
    assert_admit_replay(
        &meshes.admitted(&mutated_sealed).await,
        ReplayRefusal::Replayed,
    );
    assert_admit_replay(
        &meshes.admitted(&seq0_sealed).await,
        ReplayRefusal::Replayed,
    );

    let (_, ok128) = admit_seq(&meshes, &seq0, 128).await;
    assert_admit_ok(&ok128);
    assert_admit_replay(&meshes.admitted(&seq0_sealed).await, ReplayRefusal::TooOld);

    let (seq1_sealed, ok1) = admit_seq(&meshes, &seq0, 1).await;
    assert_admit_ok(&ok1);
    assert_admit_replay(
        &meshes.admitted(&seq1_sealed).await,
        ReplayRefusal::Replayed,
    );

    let (seq130_sealed, ok130) = admit_seq(&meshes, &seq0, 130).await;
    assert_admit_ok(&ok130);
    let (_, too_old2) = admit_seq(&meshes, &seq0, 2).await;
    assert_admit_replay(&too_old2, ReplayRefusal::TooOld);

    r12_receiver_max_and_retired_retention(meshes, seq0, &seq130_sealed).await;
}

async fn r12_receiver_max_and_retired_retention(
    meshes: Meshes,
    mut max_binding: RequestBinding,
    seq66_sealed: &super::super::Sealed,
) {
    max_binding.caller.runtime = runtime("fresh-max-caller");
    max_binding.sequence = u64::MAX;
    assert_admit_replay(
        &meshes.admitted(&meshes.sealed(&max_binding).await).await,
        ReplayRefusal::Exhausted,
    );
    assert!(
        meshes
            .host
            .replay
            .lock()
            .unwrap()
            .inspect(&max_binding.caller, 0)
            .is_ok()
    );

    meshes.caller.close().await.unwrap();
    assert_admit_replay(
        &meshes
            .host
            .admit(
                &seq66_sealed.protected,
                &seq66_sealed.proof,
                &protocol(),
                counter_permission,
            )
            .await,
        ReplayRefusal::Replayed,
    );
    meshes.host.close().await.unwrap();
}

async fn r12_assert_sender_max_and_no_auto_resend(
    caller: &Node,
    host: &Node,
    calls: &Arc<Mutex<u64>>,
    remote: &RemoteCaller,
) {
    let seq_before_uncertain = caller.issue(&host.runtime).unwrap();
    let uncertain_outcome =
        RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), "UnexposedRoute")
            .with_timeout(SHORT_WAIT)
            .call::<_, u64>("increment", (1_u64,))
            .await;
    assert!(
        matches!(
            uncertain_outcome,
            Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
        ),
        "{uncertain_outcome:?}"
    );
    let seq_after_uncertain = caller.issue(&host.runtime).unwrap();
    assert_eq!(seq_after_uncertain, seq_before_uncertain + 2);

    {
        let mut sequences = caller.sequences.lock().unwrap();
        sequences.insert(host.runtime.clone(), RequestSequence::at(u64::MAX - 1));
    }
    assert_eq!(
        remote.call::<_, u64>("increment", (1_u64,)).await.unwrap(),
        5
    );
    assert_eq!(*calls.lock().unwrap(), 3);

    let exhausted = remote.call::<_, u64>("increment", (1_u64,)).await;
    assert!(
        matches!(
            exhausted,
            Err(RemoteCallError::Refused(RemoteRefusal::Sequence(
                SequenceExhausted
            )))
        ),
        "{exhausted:?}"
    );
    assert_eq!(*calls.lock().unwrap(), 3);
}

#[derive(Debug, Eq, PartialEq)]
enum RawReplyOutcome {
    NoReply,
    RepliedOk,
    RepliedErr,
}

async fn send_raw_sealed(
    caller: &Node,
    route_key: &str,
    sealed: &super::super::Sealed,
    wait: Duration,
) -> RawReplyOutcome {
    let replies = caller
        .session
        .native()
        .get(route_key)
        .payload(sealed.protected.clone())
        .attachment(sealed.proof.to_vec())
        .target(QueryTarget::BestMatching)
        .consolidation(ConsolidationMode::None)
        .timeout(wait)
        .await
        .unwrap();
    match replies.recv_async().await {
        Err(_closed) => RawReplyOutcome::NoReply,
        Ok(reply) => match reply.result() {
            Ok(_sample) => RawReplyOutcome::RepliedOk,
            Err(_reply_error) => RawReplyOutcome::RepliedErr,
        },
    }
}

struct RoutedReplayFixture {
    router_addr: String,
    router_first: Node,
    host: Node,
    caller: Node,
    calls: Arc<Mutex<u64>>,
    exposure: Exposure,
    route_key: String,
    node_disc: String,
}

async fn r12_open_routed_fixture() -> RoutedReplayFixture {
    let reserved = reserve_listener();
    let router_addr = format!("localhost:{}", reserved.local_addr().unwrap().port());
    drop(reserved);
    let router_first = open_router_with_retry(&router_addr).await;

    let host = open(
        NODE,
        Network::client(ConnectionEndpoints::new(vec![router_addr.clone()])),
        |double| double,
    )
    .await;
    let caller = open(
        CALLER,
        Network::client(ConnectionEndpoints::new(vec![router_addr.clone()])),
        |double| double,
    )
    .await;
    let calls = Arc::new(Mutex::new(0_u64));
    let exposure = host
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            Counting {
                calls: Arc::clone(&calls),
            },
        )
        .await
        .unwrap();

    let route_key = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
    let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
    let _signed = publish_protocols_discovery(
        &host,
        &[PROTOCOL, "UnexposedRoute"],
        ForwardingSupport::Disabled,
    )
    .await;
    await_route_ready(caller.session.native(), &node_disc).await;
    await_route_ready(caller.session.native(), &route_key).await;

    RoutedReplayFixture {
        router_addr,
        router_first,
        host,
        caller,
        calls,
        exposure,
        route_key,
        node_disc,
    }
}

async fn r12_send_initial_captured(
    fixture: &RoutedReplayFixture,
    pair: &Meshes,
) -> super::super::Sealed {
    let captured_binding = pair.binding(NODE, "increment");
    assert_eq!(captured_binding.sequence, 0);
    let captured_sealed = pair.sealed(&captured_binding).await;
    assert_eq!(
        send_raw_sealed(
            &fixture.caller,
            &fixture.route_key,
            &captured_sealed,
            Duration::from_secs(5),
        )
        .await,
        RawReplyOutcome::RepliedOk
    );
    assert_eq!(*fixture.calls.lock().unwrap(), 1);
    captured_sealed
}

async fn r12_verify_replay_after_router_restart(
    fixture: &RoutedReplayFixture,
    pair: &Meshes,
    captured_sealed: &super::super::Sealed,
) {
    let replayed_outcome = send_raw_sealed(
        &fixture.caller,
        &fixture.route_key,
        captured_sealed,
        SHORT_WAIT,
    )
    .await;
    assert_eq!(replayed_outcome, RawReplyOutcome::NoReply);
    assert_admit_replay(
        &pair.admitted(captured_sealed).await,
        ReplayRefusal::Replayed,
    );
    assert_eq!(*fixture.calls.lock().unwrap(), 2);
}

async fn r12_await_live_call_after_restart(remote: &RemoteCaller) -> u64 {
    loop {
        match remote.call::<_, u64>("increment", (1_u64,)).await {
            Ok(value) => return value,
            Err(
                RemoteCallError::Refused(RemoteRefusal::Unreachable)
                | RemoteCallError::Uncertain(
                    RemoteUncertainty::NoReply | RemoteUncertainty::Transport,
                ),
            ) => sleep(Duration::from_millis(20)).await,
            Err(other) => panic!("unexpected post-restart reconnect error: {other:?}"),
        }
    }
}

impl RoutedReplayFixture {
    async fn close(self, router_second: Node) {
        self.exposure.withdraw().await.unwrap();
        self.caller.close().await.unwrap();
        self.host.close().await.unwrap();
        router_second.close().await.unwrap();
    }
}

async fn r12_router_reconnect_and_sender_max() {
    let fixture = r12_open_routed_fixture().await;
    let pair = Meshes {
        host: Arc::clone(&fixture.host),
        caller: Arc::clone(&fixture.caller),
    };
    let captured_sealed = r12_send_initial_captured(&fixture, &pair).await;

    fixture.router_first.close().await.unwrap();
    let router_second = open_router_with_retry(&fixture.router_addr).await;
    await_route_ready(fixture.caller.session.native(), &fixture.node_disc).await;
    await_route_ready(fixture.caller.session.native(), &fixture.route_key).await;

    // Prove live connectivity through router_second first so the subsequent
    // replay rejection cannot pass vacuously on stale pre-reconnect state.
    let remote = RemoteCaller::new(pooled(&fixture.caller), NODE.parse().unwrap(), PROTOCOL);
    let post_restart_value = r12_await_live_call_after_restart(&remote).await;
    assert_eq!(post_restart_value, 5);
    assert_eq!(*fixture.calls.lock().unwrap(), 2);

    r12_verify_replay_after_router_restart(&fixture, &pair, &captured_sealed).await;

    r12_assert_sender_max_and_no_auto_resend(
        &fixture.caller,
        &fixture.host,
        &fixture.calls,
        &remote,
    )
    .await;

    fixture.close(router_second).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r12_replay_window_eviction_same_seq_mutated_cmd_reconnect_retirement_and_max_exhaustion() {
    timeout(BOUND, async {
        r12_window_and_receiver_max().await;
        r12_router_reconnect_and_sender_max().await;
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// R18: Sibling Exposure continues serving during individual Exposure::withdraw,
//      direct unit tests for MeshCloseError::combine + Display + Error::source(),
//      and live dual-Serving coexisting teardown error conservation.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct SyntheticTeardownCause(&'static str);

impl fmt::Display for SyntheticTeardownCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl Error for SyntheticTeardownCause {}

fn close_error_tag(error: &MeshCloseError) -> &'static str {
    match error {
        MeshCloseError::Withdraw(_) => "withdraw",
        MeshCloseError::Serving(_) => "serving",
        MeshCloseError::Close(_) => "close",
        MeshCloseError::Multiple { .. } => "multiple",
        MeshCloseError::Abandoned => "abandoned",
    }
}

fn flatten_tags(error: &MeshCloseError) -> Vec<&'static str> {
    let MeshCloseError::Multiple { first, rest } = error else {
        return vec![close_error_tag(error)];
    };
    let mut tags = vec![close_error_tag(first)];
    tags.extend(rest.iter().map(close_error_tag));
    tags
}

async fn r18_leaf_and_pair_unit_checks() {
    let join_err = tokio::spawn(async { panic!("serving-leaf") })
        .await
        .unwrap_err();
    let serving_leaf = MeshCloseError::Serving(join_err);
    assert!(serving_leaf.to_string().contains("did not join"));
    assert!(serving_leaf.source().is_some());

    let close_leaf = MeshCloseError::Close(Box::new(SyntheticTeardownCause("close-leaf-direct")));
    assert!(close_leaf.to_string().contains("session did not close"));
    assert_eq!(
        close_leaf.source().unwrap().to_string(),
        "close-leaf-direct"
    );

    let mut serving_and_close = None;
    MeshCloseError::combine(&mut serving_and_close, serving_leaf);
    MeshCloseError::combine(&mut serving_and_close, close_leaf);
    let sc = serving_and_close.unwrap();
    assert_eq!(flatten_tags(&sc), ["serving", "close"]);

    let mut withdraw_and_close = None;
    MeshCloseError::combine(
        &mut withdraw_and_close,
        MeshCloseError::Withdraw(Box::new(SyntheticTeardownCause("withdraw-pair"))),
    );
    MeshCloseError::combine(
        &mut withdraw_and_close,
        MeshCloseError::Close(Box::new(SyntheticTeardownCause("close-pair"))),
    );
    let wc = withdraw_and_close.unwrap();
    assert_eq!(flatten_tags(&wc), ["withdraw", "close"]);
}

async fn r18_combine_unit_checks() {
    r18_leaf_and_pair_unit_checks().await;
    let join_err_a = tokio::spawn(async { panic!("serving-task-a") })
        .await
        .unwrap_err();
    let join_err_b = tokio::spawn(async { panic!("serving-task-b") })
        .await
        .unwrap_err();
    let join_err_c = tokio::spawn(async { panic!("serving-task-c") })
        .await
        .unwrap_err();

    let mut combined_ws = None;
    MeshCloseError::combine(
        &mut combined_ws,
        MeshCloseError::Withdraw(Box::new(SyntheticTeardownCause("withdraw-leaf"))),
    );
    MeshCloseError::combine(&mut combined_ws, MeshCloseError::Serving(join_err_a));
    let ws = combined_ws.unwrap();
    assert!(ws.to_string().contains("2 failures"), "{ws}");
    assert!(ws.to_string().contains("could not be withdrawn"), "{ws}");
    let ws_first = ws.source().expect("Multiple::source points to first");
    assert_eq!(ws_first.source().unwrap().to_string(), "withdraw-leaf");
    assert_eq!(flatten_tags(&ws), ["withdraw", "serving"]);

    let nested = MeshCloseError::Multiple {
        first: Box::new(MeshCloseError::Serving(join_err_b)),
        rest: vec![MeshCloseError::Close(Box::new(SyntheticTeardownCause(
            "close-leaf",
        )))],
    };
    let mut combined_four = None;
    MeshCloseError::combine(
        &mut combined_four,
        MeshCloseError::Withdraw(Box::new(SyntheticTeardownCause("first-withdraw"))),
    );
    MeshCloseError::combine(&mut combined_four, nested);
    MeshCloseError::combine(&mut combined_four, MeshCloseError::Serving(join_err_c));
    let four = combined_four.unwrap();
    assert!(four.to_string().contains("4 failures"), "{four}");
    assert_eq!(
        flatten_tags(&four),
        ["withdraw", "serving", "close", "serving"]
    );
}

async fn r18_await_primary_and_sibling_routes(caller: &Node) {
    for key in [
        String::from(node_key(&NODE.parse().unwrap()).unwrap()),
        String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap()),
        String::from(actor_key(&NODE.parse().unwrap(), SIBLING_PROTOCOL).unwrap()),
    ] {
        await_route_ready(caller.session.native(), &key).await;
    }
}

async fn r18_assert_sibling_live_and_new_primary_rejected(
    caller: &Node,
    sibling_calls: &Arc<Mutex<u64>>,
) {
    let sibling_caller = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), SIBLING_PROTOCOL);
    let sibling_result = sibling_caller
        .call::<_, u64>("increment", (1_u64,))
        .await
        .unwrap();
    assert_eq!(sibling_result, 5);
    assert_eq!(*sibling_calls.lock().unwrap(), 1);

    let rejected_new = RemoteCaller::new(pooled(caller), NODE.parse().unwrap(), PROTOCOL)
        .with_timeout(SHORT_WAIT)
        .call::<_, u64>("increment", (2_u64,))
        .await;
    assert!(matches!(
        rejected_new,
        Err(RemoteCallError::Uncertain(RemoteUncertainty::NoReply))
    ));
}

async fn r18_sibling_progress_during_withdraw(meshes: &Meshes) {
    let _signed = publish_protocols_discovery(
        &meshes.host,
        &[PROTOCOL, SIBLING_PROTOCOL],
        ForwardingSupport::Disabled,
    )
    .await;
    let (entered, accepted) = oneshot::channel();
    let release = Arc::new(Notify::new());
    let primary_exposure = meshes
        .host
        .expose(
            PROTOCOL,
            ExposureReach::Cluster,
            Gated {
                entered: Mutex::new(Some(entered)),
                release: Arc::clone(&release),
            },
        )
        .await
        .unwrap();
    let sibling_calls = Arc::new(Mutex::new(0_u64));
    let sibling_exposure = meshes
        .host
        .expose(
            SIBLING_PROTOCOL,
            ExposureReach::Cluster,
            Counting {
                calls: Arc::clone(&sibling_calls),
            },
        )
        .await
        .unwrap();

    r18_await_primary_and_sibling_routes(&meshes.caller).await;

    let primary_caller = RemoteCaller::new(pooled(&meshes.caller), NODE.parse().unwrap(), PROTOCOL);
    let in_flight =
        tokio::spawn(async move { primary_caller.call::<_, u64>("increment", (1_u64,)).await });
    accepted.await.unwrap();

    let mut withdrawing = tokio::spawn(primary_exposure.withdraw());
    let withdraw_pending = timeout(SHORT_WAIT, &mut withdrawing).await;
    assert!(withdraw_pending.is_err());

    r18_assert_sibling_live_and_new_primary_rejected(&meshes.caller, &sibling_calls).await;

    release.notify_one();
    withdrawing.await.unwrap().unwrap();
    let in_flight_result = in_flight.await.unwrap().unwrap();
    assert_eq!(in_flight_result, 5);
    sibling_exposure.withdraw().await.unwrap();
}

async fn r18_make_failing_exposure(
    host: &Node,
    suffix: &'static str,
    joined_tasks: &Arc<AtomicUsize>,
) -> Exposure {
    let key = actor_key(&NODE.parse().unwrap(), suffix).unwrap();
    let Retaining { queryable, .. } = retaining(&host.session, key, RouteCompleteness::Incomplete)
        .await
        .unwrap();
    let (stop_tx, stop_rx) = oneshot::channel();
    let joined_c = Arc::clone(joined_tasks);
    let serving = tokio::spawn(async move {
        let _stopped = stop_rx.await;
        joined_c.fetch_add(1, Ordering::Release);
        panic!("live serving panic {suffix}");
    });
    Exposure::new(queryable, stop_tx, serving)
}

async fn r18_live_mesh_close_discovery_failure(meshes: &Meshes) {
    let joined_tasks = Arc::new(AtomicUsize::new(0));
    let prepared = meshes
        .host
        .prepare_advertisement(Vec::new(), ForwardingSupport::Disabled)
        .await
        .unwrap();
    let failing_discovery =
        r18_make_failing_exposure(&meshes.host, "FailingDiscovery", &joined_tasks).await;
    *meshes
        .host
        .discovery
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = DiscoveryPublication::Published {
        advertisement: Box::new(prepared.advertisement),
        signed: Arc::new(Mutex::new(prepared.signed)),
        exposure: failing_discovery,
    };

    let close_err = meshes
        .host
        .close()
        .await
        .expect_err("Mesh::close must preserve failing discovery serving task");
    assert_eq!(joined_tasks.load(Ordering::Acquire), 1);
    assert_eq!(flatten_tags(&close_err), ["serving"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r18_sibling_exposure_progresses_during_withdrawal_and_coexisting_errors_survive() {
    timeout(BOUND, async {
        r18_combine_unit_checks().await;
        let meshes = Meshes::linked(|double| double, |double| double).await;
        r18_sibling_progress_during_withdraw(&meshes).await;
        r18_live_mesh_close_discovery_failure(&meshes).await;
        meshes.caller.close().await.unwrap();
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// C-04 whitebox completion: exact-byte old-generation Sealed replay & stale
// gen-1 signed reply cannot mutate gen-2.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c04_old_generation_sealed_replay_and_stale_reply_cannot_mutate_new_generation() {
    timeout(BOUND, async {
        // Generation 1: capture exact-byte Sealed request AND signed gen-1 reply.
        let gen1 = Meshes::open(|identity| identity).await;
        let gen1_binding = gen1.binding(NODE, "increment");
        let gen1_request = gen1.sealed(&gen1_binding).await;
        let gen1_reply_bytes = envelope::encode_reply(&gen1_binding, &Value::from(1_u64)).unwrap();
        let gen1_reply = gen1
            .host
            .seal(gen1_reply_bytes, ProofSubject::Reply(&gen1_binding))
            .await
            .unwrap();
        gen1.host.close().await.unwrap();

        // Boot Generation 2 on the exact same NodeAid.
        let gen2_host = open(NODE, listening(), |double| double).await;
        let gen2_addr = bound_locator(&gen2_host).await;
        let gen2_caller = open(CALLER, connecting_to(gen2_addr), |double| double).await;
        assert_ne!(gen2_host.runtime, gen1_binding.target.runtime);

        // 1. Exact-byte gen-1 Sealed request rejected as Misrouted on gen-2.
        let replay_refused = gen2_host
            .admit(
                &gen1_request.protected,
                &gen1_request.proof,
                &protocol(),
                counter_permission,
            )
            .await;
        assert!(
            matches!(replay_refused, Err(InboundRefusal::Misrouted)),
            "gen-1 Sealed replay on gen-2 must fail Misrouted: {replay_refused:?}"
        );

        // 2. Injecting gen-1 signed reply onto a gen-2 call yields Uncertain(Unverified).
        let route = String::from(actor_key(&NODE.parse().unwrap(), PROTOCOL).unwrap());
        let node_disc = String::from(node_key(&NODE.parse().unwrap()).unwrap());
        let raw_q = gen2_host
            .session
            .native()
            .declare_queryable(route.clone())
            .await
            .unwrap();
        let _signed = publish_counter_discovery(&gen2_host, ForwardingSupport::Disabled).await;
        await_route_ready(gen2_caller.session.native(), &node_disc).await;
        await_route_ready(gen2_caller.session.native(), &route).await;

        let stale_injector = tokio::spawn(async move {
            let query = raw_q.recv_async().await.unwrap();
            query
                .reply(query.key_expr().clone(), gen1_reply.protected)
                .attachment(gen1_reply.proof.into_vec())
                .await
                .unwrap();
            raw_q.undeclare().await.unwrap();
        });
        let stale_outcome =
            RemoteCaller::new(pooled(&gen2_caller), NODE.parse().unwrap(), PROTOCOL)
                .with_timeout(Duration::from_secs(2))
                .call::<_, u64>("increment", (1_u64,))
                .await;
        assert!(
            matches!(
                stale_outcome,
                Err(RemoteCallError::Uncertain(RemoteUncertainty::Unverified(_)))
            ),
            "stale gen-1 reply on gen-2 call must fail Uncertain(Unverified): {stale_outcome:?}"
        );
        stale_injector.await.unwrap();
        await_route_withdrawn(gen2_caller.session.native(), &route).await;

        // 3. Genuine gen-2 exposure serves cleanly with zero prior mutation.
        let calls = Arc::new(Mutex::new(0_u64));
        let gen2_exposure = gen2_host
            .expose(
                PROTOCOL,
                ExposureReach::Cluster,
                Counting {
                    calls: Arc::clone(&calls),
                },
            )
            .await
            .unwrap();
        await_route_ready(gen2_caller.session.native(), &route).await;
        let genuine = RemoteCaller::new(pooled(&gen2_caller), NODE.parse().unwrap(), PROTOCOL)
            .call::<_, u64>("increment", (1_u64,))
            .await
            .unwrap();
        assert_eq!(genuine, 5);
        assert_eq!(*calls.lock().unwrap(), 1);

        gen2_exposure.withdraw().await.unwrap();
        gen2_caller.close().await.unwrap();
        gen2_host.close().await.unwrap();
        gen1.caller.close().await.unwrap();
    })
    .await
    .unwrap();
}
