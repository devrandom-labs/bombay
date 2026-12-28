use core::num::{NonZeroU32, NonZeroU64};

use super::super::envelope::{self, EnvelopeError, request_binding};
use super::super::key;
use super::super::mesh::actor_key;
use super::wire::{
    JOB_WIRE_SCHEMA_VERSION, ReceivedJob, WireJobOrigin, WireJobReply, WireJobReplyKind,
    WireJobReplyOutcome, WireJobRequest, WireJobRequestKind, WireJobRun, WireOccurrence,
};
use super::{
    InboundJobDelivery, JobDeliveryOutcome, JobExposure, JobRouteError, ResolvedJobPeer,
    ZenohJobError, ZenohJobTransport, job_key, job_protocol_name,
};
use crate::ports::identity::{
    ActorHost, ActorName, CallerSession, DeploymentId, NodeAid, Operation, OperationName,
    OperationPermission, PrincipalAid, RequestBinding, RequestScope, RuntimeSessionId,
    ScopedActorId, TenantId,
};
use crate::ports::job::{
    EventOrigin, IdempotencyKey, JobAttempt, JobDelivery, JobId, JobOrigin, JobOutcome,
    JobQueueName, JobReach, Occurrence, PriorAttempt, RowOrigin,
};

const NODE: &str = "EBfdlu8R27Fbx-ehrqwImnK-8Cm79sqbAQ4MmvEAYqao";
const CALLER: &str = "DGNhbGxlcgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("job-unit")).expect("valid deployment")
}

fn node_aid() -> NodeAid {
    NODE.parse().expect("valid node AID")
}

fn queue(name: &str) -> JobQueueName {
    JobQueueName::new(name).expect("valid queue name")
}

fn run_number(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("non-zero")
}

fn sample_binding(name: &str) -> RequestBinding {
    let protocol = job_protocol_name(&queue(name)).expect("valid protocol");
    let node = node_aid();
    RequestBinding {
        caller: CallerSession {
            principal: CALLER.parse::<PrincipalAid>().expect("valid caller"),
            runtime: RuntimeSessionId::try_from(Box::from("caller-rt")).expect("valid rt"),
        },
        deployment: deployment(),
        scope: RequestScope {
            tenant: TenantId::try_from(Box::from("default")).expect("valid tenant"),
            actor: ScopedActorId {
                controller: PrincipalAid::from(node.clone()),
                name: ActorName::try_from(Box::from(protocol.as_str())).expect("valid actor"),
            },
            protocol,
            operation: Operation {
                name: OperationName::try_from(Box::from("deliver")).expect("valid op"),
                permission: OperationPermission::Send,
            },
        },
        target: ActorHost {
            node,
            runtime: RuntimeSessionId::try_from(Box::from("target-rt")).expect("valid rt"),
            generation: 0,
        },
        sequence: 7,
        grant_issuer: CALLER.parse::<PrincipalAid>().expect("valid issuer"),
        authority_revision: 0,
        forwarding: None,
    }
}

fn sample_wire_request() -> WireJobRequest {
    WireJobRequest {
        version: JOB_WIRE_SCHEMA_VERSION,
        kind: WireJobRequestKind::DeliverV2,
        queue: "ledger".into(),
        origin: WireJobOrigin::Event {
            stream: Box::from([0x00, 0xff, 0x10, 0xfe]),
            version: run_number(u64::MAX),
            index: 3,
        },
        run: WireJobRun {
            id: [0xa5; 32],
            occurrence: WireOccurrence::Repeat(run_number(5)),
            attempt: NonZeroU32::MIN,
        },
        payload: Box::from([0x01, 0x02, 0x80, 0xff]),
    }
}

#[test]
fn job_route_validation() {
    let dep = deployment();
    let node = node_aid();

    assert_eq!(
        job_protocol_name(&queue("ledger")).expect("valid").as_str(),
        "job/ledger"
    );
    let key = job_key(&dep, &node, &queue("ledger")).expect("valid job key");
    assert_eq!(
        key.as_str(),
        format!("bombay/v1/job-unit/{NODE}/job/ledger")
    );

    let longest = queue(&"q".repeat(JobQueueName::MAX_LEN));
    assert!(job_protocol_name(&longest).is_ok());
    assert!(job_key(&dep, &node, &longest).is_ok());

    for traversal in [".", ".."] {
        let refused = queue(traversal);
        assert!(
            matches!(
                job_protocol_name(&refused),
                Err(JobRouteError::InvalidQueue { queue }) if queue == refused
            ),
            "job_protocol_name must refuse `{traversal}`"
        );
        assert!(
            matches!(
                job_key(&dep, &node, &refused),
                Err(JobRouteError::InvalidQueue { queue }) if queue == refused
            ),
            "job_key must refuse `{traversal}`"
        );
    }
}

#[test]
fn actor_key_enforces_single_segment_and_preserves_refusal_variants() {
    let dep = deployment();
    let node = node_aid();
    assert_eq!(
        actor_key(&dep, &node, "job/ledger"),
        Err(key::Error::ReservedCharacter)
    );
    assert_eq!(
        actor_key(&dep, &node, "a//b"),
        Err(key::Error::EmptySegment)
    );
    assert_eq!(
        actor_key(&dep, &node, "a/../b"),
        Err(key::Error::TraversalSegment)
    );
    assert_eq!(actor_key(&dep, &node, "a/*/b"), Err(key::Error::Wildcard));
    assert_eq!(
        actor_key(&dep, &node, "a/b?c"),
        Err(key::Error::ReservedCharacter)
    );
    assert!(actor_key(&dep, &node, "Counter").is_ok());
}

#[test]
fn a_job_keeps_its_queue_origin_occurrence_and_attempt_across_the_wire() {
    let binding = sample_binding("ledger");
    let name = queue("ledger");
    let id = JobId::from_bytes([0x5a; 32]);
    let attempt_number = NonZeroU32::new(7).expect("non-zero");
    for origin in [
        JobOrigin::Event(EventOrigin::new([0x00, 0xff], run_number(u64::MAX), 3)),
        JobOrigin::StateRow(RowOrigin::new(*b"rows", [0xfe], run_number(9), u32::MAX)),
        JobOrigin::Caller(IdempotencyKey::from_random([0x11; 16])),
    ] {
        for occurrence in [Occurrence::Single, Occurrence::Repeat(run_number(4))] {
            let attempt = JobAttempt::new(
                JobDelivery::received(
                    name.clone(),
                    origin.clone(),
                    id,
                    occurrence,
                    [0x01, 0x80, 0xff],
                ),
                (),
                attempt_number,
                PriorAttempt::Resolved,
            );
            let encoded =
                envelope::encode_request(&binding, &WireJobRequest::from_attempt(&attempt))
                    .expect("encode request");
            assert_eq!(
                request_binding(&encoded).expect("request_binding succeeds"),
                binding
            );
            let decoded = envelope::decode_request_as::<WireJobRequest>(&encoded)
                .expect("decode_request_as succeeds");
            let job = decoded.arguments.into_validated().expect("valid wire job");
            let inbound = InboundJobDelivery {
                caller: binding.caller.clone(),
                scope: binding.scope.clone(),
                job,
            };
            let delivery = inbound.delivery();
            assert_eq!(delivery.queue(), &name);
            assert_eq!(delivery.origin(), &origin);
            assert_eq!(delivery.id(), &id);
            assert_eq!(delivery.occurrence(), occurrence);
            assert_eq!(delivery.reach(), JobReach::OtherStore);
            assert_eq!(delivery.payload(), &[0x01, 0x80, 0xff]);
            assert_eq!(inbound.attempt(), attempt_number);
        }
    }
}

#[test]
fn a_reply_answers_only_the_attempt_it_names() {
    let binding = sample_binding("ledger");
    let run = sample_wire_request().run;
    let reply_bytes = envelope::encode_reply(
        &binding,
        &WireJobReply::new(run, JobDeliveryOutcome::Recorded),
    )
    .expect("encode reply");
    let reply =
        envelope::decode_reply::<WireJobReply>(&reply_bytes, &binding).expect("decode reply");
    assert_eq!(reply.version, JOB_WIRE_SCHEMA_VERSION);
    assert_eq!(reply.kind, WireJobReplyKind::ReplyV2);
    assert_eq!(reply.outcome, WireJobReplyOutcome::Recorded);
    assert!(reply.answers(&run));

    for other in [
        WireJobRun { id: [0; 32], ..run },
        WireJobRun {
            occurrence: WireOccurrence::Single,
            ..run
        },
        WireJobRun {
            attempt: NonZeroU32::MAX,
            ..run
        },
    ] {
        assert!(!reply.answers(&other), "{other:?}");
    }
}

#[test]
fn only_a_reported_commit_finishes_the_job() {
    for (reported, expected) in [
        (JobDeliveryOutcome::Committed, JobOutcome::Done),
        (JobDeliveryOutcome::Recorded, JobOutcome::Done),
        (JobDeliveryOutcome::TransportAccepted, JobOutcome::Retry),
        (JobDeliveryOutcome::Rejected, JobOutcome::Retry),
        (JobDeliveryOutcome::Uncertain, JobOutcome::Retry),
    ] {
        assert_eq!(
            JobOutcome::from(WireJobReplyOutcome::from(reported)),
            expected,
            "{reported:?}"
        );
    }
}

#[test]
fn wire_request_negative_cases_are_refused() {
    let binding = sample_binding("ledger");
    let encoded =
        envelope::encode_request(&binding, &sample_wire_request()).expect("encode request");

    let mut invalid_utf8 = encoded.clone();
    let marker = b"\"payload\":[";
    let pos = invalid_utf8
        .windows(marker.len())
        .position(|window| window == marker)
        .expect("payload field present");
    invalid_utf8.splice(pos..pos, [0xff, 0xfe]);
    assert!(matches!(
        request_binding(&invalid_utf8),
        Err(EnvelopeError::Malformed(_))
    ));

    let dup_json = String::from_utf8(encoded.clone()).expect("utf8").replacen(
        "\"version\":2,",
        "\"version\":2,\"version\":2,",
        1,
    );
    assert!(matches!(
        envelope::decode_request_as::<WireJobRequest>(dup_json.as_bytes()),
        Err(EnvelopeError::Malformed(_))
    ));

    let unknown_field = String::from_utf8(encoded).expect("utf8").replacen(
        "\"version\":2,",
        "\"version\":2,\"extra\":true,",
        1,
    );
    assert!(matches!(
        envelope::decode_request_as::<WireJobRequest>(unknown_field.as_bytes()),
        Err(EnvelopeError::Malformed(_))
    ));
}

#[test]
fn wire_request_semantic_bounds_are_refused() {
    let mut old_version = sample_wire_request();
    old_version.version = NonZeroU64::MIN;
    assert!(old_version.into_validated().is_none());

    for bad_queue in ["", "Ledger", "a/b", "a*"] {
        let mut request = sample_wire_request();
        request.queue = bad_queue.into();
        assert!(
            request.into_validated().is_none(),
            "must refuse queue `{bad_queue}`"
        );
    }

    for bad_key in [0, 513] {
        let mut request = sample_wire_request();
        request.origin = WireJobOrigin::Caller {
            key: vec![0x2a; bad_key].into(),
        };
        assert!(
            request.into_validated().is_none(),
            "must refuse a caller key of {bad_key} bytes"
        );
    }

    assert!(sample_wire_request().into_validated().is_some());
}

#[test]
fn inbound_delivery_debug_redacts_payload_and_origin_bytes_and_types_are_send_sync_unpin() {
    fn assert_send_sync_unpin<T: Send + Sync + Unpin>() {}

    #[expect(
        dead_code,
        reason = "compile-time Send + Sync + Unpin proof for generic public types"
    )]
    fn assert_generic_send_sync_unpin<Id: super::MeshIdentity, Resolver: Send + Sync + Unpin>() {
        assert_send_sync_unpin::<JobExposure<Id>>();
        assert_send_sync_unpin::<ZenohJobTransport<Id, Resolver>>();
    }

    assert_send_sync_unpin::<InboundJobDelivery>();
    assert_send_sync_unpin::<ResolvedJobPeer>();
    assert_send_sync_unpin::<JobRouteError>();
    assert_send_sync_unpin::<JobDeliveryOutcome>();
    assert_send_sync_unpin::<ZenohJobError<std::io::Error, std::io::Error>>();

    let binding = sample_binding("ledger");
    let secret_payload = b"TOP_SECRET_JOB_PAYLOAD_987654321";
    let secret_stream = b"SECRET_ENTITY_ID_12345";
    let delivery = InboundJobDelivery {
        caller: binding.caller,
        scope: binding.scope,
        job: ReceivedJob {
            delivery: JobDelivery::received(
                queue("ledger"),
                JobOrigin::Event(EventOrigin::new(*secret_stream, NonZeroU64::MIN, 0)),
                JobId::from_bytes([1; 32]),
                Occurrence::Single,
                *secret_payload,
            ),
            attempt: NonZeroU32::MIN,
        },
    };
    let rendered = format!("{delivery:?}");
    let raw_payload = format!("{:?}", secret_payload.as_slice());
    let raw_stream = format!("{:?}", secret_stream.as_slice());
    for secret in [
        "TOP_SECRET_JOB_PAYLOAD",
        "SECRET_ENTITY_ID",
        raw_payload.as_str(),
        raw_stream.as_str(),
    ] {
        assert!(
            !rendered.contains(secret),
            "Debug output must redact payload and origin bytes: {rendered}"
        );
    }
    assert!(rendered.contains(&format!("payload_len: {}", secret_payload.len())));
}
