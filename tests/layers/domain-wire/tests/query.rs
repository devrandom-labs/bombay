use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::num::{NonZeroU64, NonZeroUsize};

use bombay_domain_auth::{
    ActorHost, ActorName, AuthorityTime, AuthorizationDenial, CallerSession, DeploymentId,
    HostedActor, HostingGrant, IdentityNameError, IssuerAuthority, NodeAid, Operation,
    OperationName, OperationPermission, PrincipalAid, ProtocolName, RequestBinding, RequestScope,
    RuntimeSessionId, ScopedActorId, TenantId,
};
use bombay_domain_wire::json;
use bombay_domain_wire::query::{
    AcceptedMilestone, AcceptedReplyFrame, CollectedCommand, CollectedFanOut, CollectedQuery,
    CollectedRead, CollectionCompleteness, CollectorDecision, CommandExpectedEpoch,
    CommittedFraming, CommittedReplyFrame, DecodedReplyFrame, DuplicateResponderPolicy,
    ExpectedEpoch, FanOutCollector, FanOutDecision, FanOutTargetPolicy, MilestoneMode,
    OperationMutability, OwnedResponderAuthority, OwnershipEpoch, PeerFanOutOutcome,
    QueryCodecError, QueryCollectionError, QueryFinishError, QueryKind, QueryLimits, QueryRefusal,
    QueryTargetPolicy, QueryWireDirective, QueryWireKind, ReadConsolidation, ReplyCollector,
    ReplyConsolidationPolicy, ReplyMilestoneKind, ReplyObservation, ResponderDenial,
    ResponderGrantAuthority, ResponderGrantRefusal, ResponderIdentity, ResponderKey,
    ResponderReply, StreamTermination, VerifiedReplyFrame, WireExpectedEpoch, WireQueryDirective,
    WireResponderGrant, decode_query_directive, decode_reply_frame, decode_responder_grant,
    encode_query_directive, encode_responder_grant, verify_denial_responder_grant,
    verify_responder_grant,
};
use proptest::prelude::*;
use serde::{Deserialize, Serialize};

const NODE_A: &str = "EG5vZGUtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EG5vZGUtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_C: &str = "EG5vZGUtYwAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_D: &str = "EG5vZGUtZAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

const fn assert_boundary_traits<T: Send + Sync + Unpin>() {}

fn aid(text: &str) -> NodeAid {
    text.parse().expect("valid test node AID")
}

fn principal(text: &str) -> PrincipalAid {
    text.parse().expect("valid test principal AID")
}

fn dep(text: &str) -> DeploymentId {
    DeploymentId::try_from(Box::from(text)).expect("valid deployment")
}

fn tenant(text: &str) -> TenantId {
    TenantId::try_from(Box::from(text)).expect("valid tenant")
}

fn actor_name(text: &str) -> ActorName {
    ActorName::try_from(Box::from(text)).expect("valid actor name")
}

fn rt(text: &str) -> RuntimeSessionId {
    RuntimeSessionId::try_from(Box::from(text)).expect("valid runtime")
}

fn proto(text: &str) -> ProtocolName {
    ProtocolName::try_from(Box::from(text)).expect("valid protocol")
}

fn op_name(text: &str) -> OperationName {
    OperationName::try_from(Box::from(text)).expect("valid operation name")
}

fn epoch(value: u64) -> OwnershipEpoch {
    OwnershipEpoch::new(NonZeroU64::new(value).expect("non-zero epoch"))
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("non-zero usize")
}

fn host(node: &str, runtime: &str, generation: u64) -> ActorHost {
    ActorHost {
        node: aid(node),
        runtime: rt(runtime),
        generation,
    }
}

fn responder(node: &str, runtime: &str, generation: u64, ep: Option<u64>) -> ResponderIdentity {
    ResponderIdentity {
        host: host(node, runtime, generation),
        epoch: ep.map(epoch),
    }
}

fn sample_request() -> RequestBinding {
    RequestBinding {
        caller: CallerSession {
            principal: principal(NODE_B),
            runtime: rt("rt-caller"),
        },
        deployment: dep("dep-prod"),
        scope: RequestScope {
            tenant: tenant("tenant-a"),
            actor: ScopedActorId {
                controller: principal(NODE_C),
                name: actor_name("counter"),
            },
            protocol: proto("Counter"),
            operation: Operation {
                name: op_name("increment"),
                permission: OperationPermission::Send,
            },
        },
        target: host(NODE_A, "rt-host", 7),
        sequence: 1,
        grant_issuer: principal(NODE_C),
        authority_revision: 3,
        forwarding: None,
    }
}

fn sample_hosting_grant(request: &RequestBinding, expires_at: u64) -> HostingGrant {
    HostingGrant {
        deployment: request.deployment.clone(),
        target: HostedActor {
            actor: request.scope.actor.clone(),
            placement: request.target.clone(),
        },
        controller_revision: 5,
        expires_at: AuthorityTime(expires_at),
    }
}

#[test]
fn public_query_boundary_types_are_send_sync_unpin() {
    assert_boundary_traits::<OperationMutability>();
    assert_boundary_traits::<QueryTargetPolicy>();
    assert_boundary_traits::<FanOutTargetPolicy>();
    assert_boundary_traits::<MilestoneMode>();
    assert_boundary_traits::<ReadConsolidation>();
    assert_boundary_traits::<ReplyConsolidationPolicy>();
    assert_boundary_traits::<DuplicateResponderPolicy>();
    assert_boundary_traits::<QueryWireKind>();
    assert_boundary_traits::<QueryKind>();
    assert_boundary_traits::<QueryLimits>();
    assert_boundary_traits::<CommandExpectedEpoch>();
    assert_boundary_traits::<ExpectedEpoch>();
    assert_boundary_traits::<ResponderKey>();
    assert_boundary_traits::<ResponderIdentity>();
    assert_boundary_traits::<OwnedResponderAuthority>();
    assert_boundary_traits::<ResponderGrantAuthority<'static>>();
    assert_boundary_traits::<ResponderGrantRefusal>();
    assert_boundary_traits::<QueryRefusal>();
    assert_boundary_traits::<QueryCollectionError>();
    assert_boundary_traits::<StreamTermination>();
    assert_boundary_traits::<CollectionCompleteness>();
    assert_boundary_traits::<AcceptedMilestone>();
    assert_boundary_traits::<ResponderReply<u64>>();
    assert_boundary_traits::<ResponderDenial>();
    assert_boundary_traits::<VerifiedReplyFrame<u64>>();
    assert_boundary_traits::<ReplyObservation<u64, u8>>();
    assert_boundary_traits::<CollectorDecision>();
    assert_boundary_traits::<CollectedCommand<u64>>();
    assert_boundary_traits::<CollectedRead<u64>>();
    assert_boundary_traits::<CollectedQuery<u64>>();
    assert_boundary_traits::<QueryFinishError<u8>>();
    assert_boundary_traits::<ReplyCollector<u64, u8>>();
    assert_boundary_traits::<PeerFanOutOutcome<u64>>();
    assert_boundary_traits::<FanOutDecision>();
    assert_boundary_traits::<CollectedFanOut<u64>>();
    assert_boundary_traits::<FanOutCollector<u64>>();
    assert_boundary_traits::<QueryWireDirective>();
    assert_boundary_traits::<WireExpectedEpoch>();
    assert_boundary_traits::<WireQueryDirective>();
    assert_boundary_traits::<ReplyMilestoneKind>();
    assert_boundary_traits::<WireResponderGrant>();
    assert_boundary_traits::<CommittedFraming>();
    assert_boundary_traits::<AcceptedReplyFrame<u64>>();
    assert_boundary_traits::<CommittedReplyFrame<u64, u64>>();
    assert_boundary_traits::<DecodedReplyFrame<u64, u64>>();
    assert_boundary_traits::<QueryCodecError>();
}

#[test]
fn query_defaults_and_standard_limits_are_fail_closed() {
    assert_eq!(
        OperationMutability::default(),
        OperationMutability::Mutating
    );
    assert_eq!(
        FanOutTargetPolicy::default(),
        FanOutTargetPolicy::AllMatching
    );
    assert_eq!(MilestoneMode::default(), MilestoneMode::FinalOnly);
    assert_eq!(
        ReadConsolidation::default(),
        ReadConsolidation::LatestByResponder
    );
    assert_eq!(
        DuplicateResponderPolicy::default(),
        DuplicateResponderPolicy::FirstAuthoritative
    );
    assert_eq!(QueryWireKind::default(), QueryWireKind::Command);
    assert_eq!(CommandExpectedEpoch::default(), CommandExpectedEpoch::Any);
    assert_eq!(ExpectedEpoch::default(), ExpectedEpoch::Any);
    assert_eq!(
        QueryWireDirective::default(),
        QueryWireDirective::default_command()
    );

    let limits = QueryLimits::default();
    assert_eq!(limits, QueryLimits::standard());
    assert_eq!(limits.max_concurrent_queries.get(), 64);
    assert_eq!(limits.max_replies_per_query.get(), 64);
    assert_eq!(limits.max_fan_out_responders.get(), 32);
}

#[test]
fn query_kind_constructors_and_derived_policies() {
    assert_eq!(
        FanOutTargetPolicy::AllMatching.into_target_policy(),
        QueryTargetPolicy::AllMatching
    );
    assert_eq!(
        FanOutTargetPolicy::AllComplete.into_target_policy(),
        QueryTargetPolicy::AllComplete
    );

    let cmd = QueryKind::command();
    assert_eq!(cmd.target_policy(), QueryTargetPolicy::SingleBestMatching);
    assert_eq!(
        cmd.consolidation_policy(),
        ReplyConsolidationPolicy::PreserveMilestones
    );
    assert_eq!(cmd.wire_kind(), QueryWireKind::Command);

    let cmd_ms = QueryKind::command_with_milestones(DuplicateResponderPolicy::RefuseConflict);
    assert_eq!(
        cmd_ms,
        QueryKind::Command {
            milestones: MilestoneMode::AcceptedAndCommitted,
            duplicates: DuplicateResponderPolicy::RefuseConflict,
        }
    );

    let read = QueryKind::read(ReadConsolidation::FirstVerified);
    assert_eq!(read.target_policy(), QueryTargetPolicy::SingleBestMatching);
    assert_eq!(
        read.consolidation_policy(),
        ReplyConsolidationPolicy::Read(ReadConsolidation::FirstVerified)
    );
    assert_eq!(read.wire_kind(), QueryWireKind::Read);

    let fan_all = QueryKind::fan_out_read(
        FanOutTargetPolicy::AllMatching,
        ReadConsolidation::LatestByResponder,
        nzu(4),
    );
    assert_eq!(fan_all.target_policy(), QueryTargetPolicy::AllMatching);
    assert_eq!(
        fan_all.consolidation_policy(),
        ReplyConsolidationPolicy::Read(ReadConsolidation::LatestByResponder)
    );
    assert_eq!(fan_all.wire_kind(), QueryWireKind::FanOutRead);

    let fan_complete = QueryKind::fan_out_read(
        FanOutTargetPolicy::AllComplete,
        ReadConsolidation::None,
        nzu(2),
    );
    assert_eq!(fan_complete.target_policy(), QueryTargetPolicy::AllComplete);
    assert_eq!(
        fan_complete.consolidation_policy(),
        ReplyConsolidationPolicy::Read(ReadConsolidation::None)
    );
}

#[test]
fn query_operation_compatibility_matrix_is_fail_closed() {
    let cmd = QueryKind::command();
    let read = QueryKind::read(ReadConsolidation::LatestByResponder);
    let fan = QueryKind::fan_out_read(
        FanOutTargetPolicy::AllMatching,
        ReadConsolidation::LatestByResponder,
        nzu(4),
    );

    for mutability in [OperationMutability::ReadOnly, OperationMutability::Mutating] {
        for permission in [
            OperationPermission::Send,
            OperationPermission::Stop,
            OperationPermission::Administer,
            OperationPermission::Publish,
            OperationPermission::Subscribe,
        ] {
            let is_read_only = mutability == OperationMutability::ReadOnly
                && permission == OperationPermission::Send;

            assert_eq!(cmd.check_operation(mutability, permission), Ok(()));
            let expected_read = if is_read_only {
                Ok(())
            } else {
                Err(QueryRefusal::MutatingReadForbidden)
            };
            assert_eq!(read.check_operation(mutability, permission), expected_read);
            let expected_fan = if is_read_only {
                Ok(())
            } else {
                Err(QueryRefusal::MutatingFanOutForbidden)
            };
            assert_eq!(fan.check_operation(mutability, permission), expected_fan);
        }
    }
}

#[test]
fn expected_epoch_any_and_exact_match_boundaries() {
    let (e4, e5, e6) = (epoch(4), epoch(5), epoch(6));

    assert!(ExpectedEpoch::Any.matches(e4));
    assert!(ExpectedEpoch::Any.matches_option(None));
    assert!(ExpectedEpoch::Any.matches_option(Some(e5)));

    assert!(!ExpectedEpoch::Exact(e5).matches(e4));
    assert!(ExpectedEpoch::Exact(e5).matches(e5));
    assert!(!ExpectedEpoch::Exact(e5).matches(e6));
    assert!(!ExpectedEpoch::Exact(e5).matches_option(None));
    assert!(ExpectedEpoch::Exact(e5).matches_option(Some(e5)));
    assert!(!ExpectedEpoch::Exact(e5).matches_option(Some(e4)));
}

#[test]
fn expected_epoch_at_least_match_boundaries() {
    let (e4, e5, e6) = (epoch(4), epoch(5), epoch(6));

    assert!(!ExpectedEpoch::AtLeast(e5).matches(e4));
    assert!(ExpectedEpoch::AtLeast(e5).matches(e5));
    assert!(ExpectedEpoch::AtLeast(e5).matches(e6));
    assert!(!ExpectedEpoch::AtLeast(e5).matches_option(None));
    assert!(ExpectedEpoch::AtLeast(e5).matches_option(Some(e5)));
    assert!(ExpectedEpoch::AtLeast(e5).matches_option(Some(e6)));
    assert!(!ExpectedEpoch::AtLeast(e5).matches_option(Some(e4)));
}

#[test]
fn expected_epoch_narrows_to_command_epoch_safely() {
    let e5 = epoch(5);
    assert_eq!(
        ExpectedEpoch::Any.into_command_epoch(),
        Ok(CommandExpectedEpoch::Any)
    );
    assert_eq!(
        ExpectedEpoch::from(CommandExpectedEpoch::Any),
        ExpectedEpoch::Any
    );
    assert_eq!(
        ExpectedEpoch::Exact(e5).into_command_epoch(),
        Ok(CommandExpectedEpoch::Exact(e5))
    );
    assert_eq!(
        ExpectedEpoch::from(CommandExpectedEpoch::Exact(e5)),
        ExpectedEpoch::Exact(e5)
    );
    assert_eq!(
        ExpectedEpoch::AtLeast(e5).into_command_epoch(),
        Err(QueryRefusal::CommandRequiresExactEpoch)
    );
}

#[test]
fn query_wire_directive_command_vectors_round_trip() {
    let json_limits = json::Limits::standard();
    let cmd_dir = QueryWireDirective::Command {
        milestones: MilestoneMode::AcceptedAndCommitted,
        duplicates: DuplicateResponderPolicy::RefuseConflict,
        expected_epoch: CommandExpectedEpoch::Exact(epoch(5)),
    };
    assert_eq!(cmd_dir.kind(), QueryWireKind::Command);
    assert_eq!(cmd_dir.expected_epoch(), ExpectedEpoch::Exact(epoch(5)));
    let encoded_cmd = encode_query_directive(cmd_dir).expect("encodes command");
    assert_eq!(
        encoded_cmd,
        br#"{"kind":"command","milestones":"accepted_and_committed","duplicates":"refuse_conflict","expected_epoch":{"kind":"exact","value":5}}"#
    );
    json::check(&encoded_cmd, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_query_directive(&encoded_cmd).expect("decodes"),
        cmd_dir
    );

    assert_eq!(
        decode_query_directive(br#"{"kind":"command"}"#).expect("defaults command"),
        QueryWireDirective::default_command()
    );
    assert_eq!(
        QueryWireDirective::default_command().expected_epoch(),
        ExpectedEpoch::Any
    );
}

#[test]
fn query_wire_directive_read_and_fan_out_vectors_round_trip() {
    let json_limits = json::Limits::standard();
    let read_at_least = QueryWireDirective::Read {
        expected_epoch: ExpectedEpoch::AtLeast(epoch(9)),
    };
    assert_eq!(read_at_least.kind(), QueryWireKind::Read);
    assert_eq!(
        read_at_least.expected_epoch(),
        ExpectedEpoch::AtLeast(epoch(9))
    );
    let encoded_read = encode_query_directive(read_at_least).expect("encodes read");
    assert_eq!(
        encoded_read,
        br#"{"kind":"read","expected_epoch":{"kind":"at_least","value":9}}"#
    );
    json::check(&encoded_read, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_query_directive(&encoded_read).expect("decodes read"),
        read_at_least
    );

    let read_any = QueryWireDirective::Read {
        expected_epoch: ExpectedEpoch::Any,
    };
    let encoded_read_any = encode_query_directive(read_any).expect("encodes read any");
    assert_eq!(encoded_read_any, br#"{"kind":"read"}"#);
    assert_eq!(
        decode_query_directive(&encoded_read_any).expect("decodes read any"),
        read_any
    );

    let fan_exact = QueryWireDirective::FanOutRead {
        expected_epoch: ExpectedEpoch::Exact(epoch(2)),
    };
    assert_eq!(fan_exact.kind(), QueryWireKind::FanOutRead);
    assert_eq!(fan_exact.expected_epoch(), ExpectedEpoch::Exact(epoch(2)));
    let encoded_fan = encode_query_directive(fan_exact).expect("encodes fan");
    assert_eq!(
        encoded_fan,
        br#"{"kind":"fan_out_read","expected_epoch":{"kind":"exact","value":2}}"#
    );
    json::check(&encoded_fan, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_query_directive(&encoded_fan).expect("decodes fan"),
        fan_exact
    );
}

#[test]
fn query_wire_directive_rejects_cross_field_combinations() {
    assert!(matches!(
        decode_query_directive(br#"{"kind":"read","milestones":"final_only"}"#),
        Err(QueryCodecError::MilestonesRequireCommand)
    ));
    assert!(matches!(
        decode_query_directive(br#"{"kind":"fan_out_read","milestones":"accepted_and_committed"}"#),
        Err(QueryCodecError::MilestonesRequireCommand)
    ));
    assert!(matches!(
        decode_query_directive(br#"{"kind":"read","duplicates":"first_authoritative"}"#),
        Err(QueryCodecError::DuplicatesRequireCommand)
    ));
    assert!(matches!(
        decode_query_directive(br#"{"kind":"fan_out_read","duplicates":"refuse_conflict"}"#),
        Err(QueryCodecError::DuplicatesRequireCommand)
    ));
    assert!(matches!(
        decode_query_directive(
            br#"{"kind":"command","expected_epoch":{"kind":"at_least","value":3}}"#
        ),
        Err(QueryCodecError::CommandRequiresExactEpoch)
    ));
}

#[test]
fn query_wire_directive_rejects_zero_epochs_and_unknown_fields() {
    assert!(matches!(
        decode_query_directive(
            br#"{"kind":"command","expected_epoch":{"kind":"exact","value":0}}"#
        ),
        Err(QueryCodecError::ZeroEpoch)
    ));
    assert!(matches!(
        decode_query_directive(
            br#"{"kind":"read","expected_epoch":{"kind":"at_least","value":0}}"#
        ),
        Err(QueryCodecError::ZeroEpoch)
    ));
    assert!(matches!(
        decode_query_directive(br#"{"kind":"read","extra":1}"#),
        Err(QueryCodecError::Malformed(_))
    ));
    assert!(matches!(
        decode_query_directive(
            br#"{"kind":"read","expected_epoch":{"kind":"exact","value":1,"extra":true}}"#
        ),
        Err(QueryCodecError::Malformed(_))
    ));
}

#[test]
fn responder_grant_fixed_vectors_and_refusals() {
    let json_limits = json::Limits::standard();
    let resp_fenced = responder(NODE_A, "rt-1", 4, Some(12));
    let encoded_grant = encode_responder_grant(&resp_fenced).expect("encodes grant");
    let expected_json =
        format!(r#"{{"node":"{NODE_A}","runtime":"rt-1","generation":4,"epoch":12}}"#);
    assert_eq!(encoded_grant, expected_json.as_bytes());
    json::check(&encoded_grant, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_responder_grant(&encoded_grant).expect("decodes grant"),
        resp_fenced
    );

    let resp_unfenced = responder(NODE_A, "rt-1", 4, None);
    let encoded_unfenced = encode_responder_grant(&resp_unfenced).expect("encodes unfenced");
    let expected_unfenced = format!(r#"{{"node":"{NODE_A}","runtime":"rt-1","generation":4}}"#);
    assert_eq!(encoded_unfenced, expected_unfenced.as_bytes());
    assert_eq!(
        decode_responder_grant(&encoded_unfenced).expect("decodes unfenced"),
        resp_unfenced
    );

    let zero_epoch = format!(r#"{{"node":"{NODE_A}","runtime":"rt-1","generation":4,"epoch":0}}"#);
    assert!(matches!(
        decode_responder_grant(zero_epoch.as_bytes()),
        Err(QueryCodecError::ZeroEpoch)
    ));
    assert!(matches!(
        decode_responder_grant(br#"{"node":"not-a-cesr-aid","runtime":"rt-1","generation":4}"#),
        Err(QueryCodecError::Identifier {
            field: "responder.node",
            ..
        })
    ));
    let empty_rt = format!(r#"{{"node":"{NODE_A}","runtime":"","generation":4}}"#);
    assert!(matches!(
        decode_responder_grant(empty_rt.as_bytes()),
        Err(QueryCodecError::Name {
            field: "responder.runtime",
            cause: IdentityNameError::Empty,
        })
    ));
    let unknown_field =
        format!(r#"{{"node":"{NODE_A}","runtime":"rt-1","generation":4,"extra":true}}"#);
    assert!(matches!(
        decode_responder_grant(unknown_field.as_bytes()),
        Err(QueryCodecError::Malformed(_))
    ));
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StubBinding {
    sequence: u64,
}

#[test]
fn two_step_reply_frame_accepted_and_committed_vectors() {
    let json_limits = json::Limits::standard();
    let resp = responder(NODE_A, "rt-host", 7, Some(3));
    let binding = StubBinding { sequence: 42 };

    let accepted = AcceptedReplyFrame::new(binding, &resp);
    let accepted_bytes = serde_json::to_vec(&accepted).expect("encodes accepted");
    let expected_accepted = format!(
        r#"{{"bombay":{{"sequence":42}},"milestone":"accepted","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":3}}}}"#
    );
    assert_eq!(accepted_bytes, expected_accepted.as_bytes());
    json::check(&accepted_bytes, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_reply_frame::<StubBinding, Option<u64>>(&accepted_bytes).expect("decodes accepted"),
        DecodedReplyFrame::Accepted {
            bombay: binding,
            responder: resp.clone(),
        }
    );

    let legacy = CommittedReplyFrame::legacy(binding, None::<u64>);
    let legacy_null = serde_json::to_vec(&legacy).expect("encodes legacy null");
    assert_eq!(legacy_null, br#"{"bombay":{"sequence":42},"output":null}"#);
    json::check(&legacy_null, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_reply_frame::<StubBinding, Option<u64>>(&legacy_null).expect("decodes Option::None"),
        DecodedReplyFrame::Committed {
            bombay: binding,
            framing: CommittedFraming::Legacy,
            responder: None,
            output: None,
        }
    );
    assert_eq!(
        decode_reply_frame::<StubBinding, ()>(&legacy_null).expect("decodes unit ()"),
        DecodedReplyFrame::Committed {
            bombay: binding,
            framing: CommittedFraming::Legacy,
            responder: None,
            output: (),
        }
    );

    let committed = CommittedReplyFrame::framed(binding, &resp, Some(99_u64));
    let committed_bytes = serde_json::to_vec(&committed).expect("encodes committed");
    json::check(&committed_bytes, b"proof", &json_limits).expect("passes json::check");
    assert_eq!(
        decode_reply_frame::<StubBinding, Option<u64>>(&committed_bytes)
            .expect("decodes committed"),
        DecodedReplyFrame::Committed {
            bombay: binding,
            framing: CommittedFraming::Explicit,
            responder: Some(resp),
            output: Some(99),
        }
    );
}

#[test]
fn two_step_reply_frame_rejects_output_on_accepted_missing_option_output_and_zero_epochs() {
    let accepted_null_output = format!(
        r#"{{"bombay":42,"milestone":"accepted","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":3}},"output":null}}"#
    );
    assert!(matches!(
        decode_reply_frame::<u64, Option<u64>>(accepted_null_output.as_bytes()),
        Err(QueryCodecError::Malformed(_))
    ));
    let accepted_zero_epoch = format!(
        r#"{{"bombay":42,"milestone":"accepted","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":0}}}}"#
    );
    assert!(matches!(
        decode_reply_frame::<u64, Option<u64>>(accepted_zero_epoch.as_bytes()),
        Err(QueryCodecError::ZeroEpoch)
    ));
    let committed_zero_epoch = format!(
        r#"{{"bombay":42,"milestone":"committed","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":0}},"output":1}}"#
    );
    assert!(matches!(
        decode_reply_frame::<u64, u64>(committed_zero_epoch.as_bytes()),
        Err(QueryCodecError::ZeroEpoch)
    ));
    // Missing "output" MUST fail even when Output = Option<u64> (never fabricate None!).
    assert!(matches!(
        decode_reply_frame::<StubBinding, Option<u64>>(
            br#"{"bombay":{"sequence":42},"milestone":"committed"}"#
        ),
        Err(QueryCodecError::Malformed(_))
    ));
    assert!(matches!(
        decode_reply_frame::<StubBinding, Option<u64>>(br#"{"bombay":{"sequence":42}}"#),
        Err(QueryCodecError::Malformed(_))
    ));
    assert!(matches!(
        decode_reply_frame::<u64, u64>(br#"{"bombay":42,"milestone":"committed"}"#),
        Err(QueryCodecError::Malformed(_))
    ));
    assert!(matches!(
        decode_reply_frame::<u64, u64>(b"not json"),
        Err(QueryCodecError::Malformed(_))
    ));
}

#[test]
fn responder_grant_verification_happy_paths_and_derives() {
    let request = sample_request();
    let hosting = sample_hosting_grant(&request, 200);
    assert_eq!(hosting.clone(), hosting);
    assert_eq!(
        IssuerAuthority::Active { revision: 5 },
        IssuerAuthority::Active { revision: 5 }
    );
    assert_ne!(
        IssuerAuthority::Active { revision: 5 },
        IssuerAuthority::Revoked
    );

    let ok_resp = ResponderIdentity {
        host: request.target.clone(),
        epoch: Some(epoch(5)),
    };
    let unfenced_resp = ResponderIdentity {
        host: request.target.clone(),
        epoch: None,
    };
    let base = ResponderGrantAuthority {
        hosting: &hosting,
        controller: IssuerAuthority::Active { revision: 5 },
        now: AuthorityTime(149),
        evidence_expires_at: AuthorityTime(150),
        authoritative_epoch: Some(epoch(5)),
        expected_epoch: ExpectedEpoch::Exact(epoch(5)),
    };
    assert_eq!(verify_responder_grant(&request, &ok_resp, &base), Ok(()));
    assert_eq!(verify_denial_responder_grant(&request, &base), Ok(()));

    for expected in [
        ExpectedEpoch::AtLeast(epoch(5)),
        ExpectedEpoch::AtLeast(epoch(4)),
        ExpectedEpoch::Any,
    ] {
        let mut auth = base.clone();
        auth.expected_epoch = expected;
        assert_eq!(verify_responder_grant(&request, &ok_resp, &auth), Ok(()));
        assert_eq!(verify_denial_responder_grant(&request, &auth), Ok(()));
    }

    let mut unfenced = base;
    unfenced.expected_epoch = ExpectedEpoch::Any;
    unfenced.authoritative_epoch = None;
    assert_eq!(
        verify_responder_grant(&request, &unfenced_resp, &unfenced),
        Ok(())
    );
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &unfenced),
        Ok(())
    );
    assert_eq!(verify_denial_responder_grant(&request, &unfenced), Ok(()));
}

#[test]
fn responder_grant_verification_precedence_and_host_expiry_refusals() {
    let request = sample_request();
    let hosting = sample_hosting_grant(&request, 200);
    let ok_resp = ResponderIdentity {
        host: request.target.clone(),
        epoch: Some(epoch(5)),
    };
    let base = ResponderGrantAuthority {
        hosting: &hosting,
        controller: IssuerAuthority::Active { revision: 5 },
        now: AuthorityTime(100),
        evidence_expires_at: AuthorityTime(150),
        authoritative_epoch: Some(epoch(5)),
        expected_epoch: ExpectedEpoch::Exact(epoch(5)),
    };

    // Precedence 1: WrongResponder beats EvidenceExpired and GrantExpired.
    let mut expired_both = base.clone();
    expired_both.now = AuthorityTime(300);
    let wrong_host = ResponderIdentity {
        host: host(NODE_B, "rt-host", 7),
        epoch: Some(epoch(5)),
    };
    assert_eq!(
        verify_responder_grant(&request, &wrong_host, &expired_both),
        Err(ResponderGrantRefusal::WrongResponder)
    );
    assert_eq!(
        verify_denial_responder_grant(&request, &expired_both),
        Err(ResponderGrantRefusal::EvidenceExpired)
    );

    // Precedence 2: EvidenceExpired at exact boundary now == evidence_expires_at.
    let mut ev_expired = base.clone();
    ev_expired.now = AuthorityTime(150);
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &ev_expired),
        Err(ResponderGrantRefusal::EvidenceExpired)
    );
    assert_eq!(
        verify_denial_responder_grant(&request, &ev_expired),
        Err(ResponderGrantRefusal::EvidenceExpired)
    );

    // Precedence 3: GrantExpired, StaleControllerRevision, UnauthorizedHost.
    let mut grant_expired = base.clone();
    grant_expired.evidence_expires_at = AuthorityTime(500);
    grant_expired.now = AuthorityTime(200);
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &grant_expired),
        Err(ResponderGrantRefusal::GrantExpired)
    );
    assert_eq!(
        verify_denial_responder_grant(&request, &grant_expired),
        Err(ResponderGrantRefusal::GrantExpired)
    );

    let mut stale_rev = base.clone();
    stale_rev.controller = IssuerAuthority::Active { revision: 6 };
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &stale_rev),
        Err(ResponderGrantRefusal::StaleControllerRevision)
    );
    assert_eq!(
        verify_denial_responder_grant(&request, &stale_rev),
        Err(ResponderGrantRefusal::StaleControllerRevision)
    );

    let mut revoked = base.clone();
    revoked.controller = IssuerAuthority::Revoked;
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &revoked),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
    assert_eq!(
        verify_denial_responder_grant(&request, &revoked),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );

    let mut wrong_dep_grant = hosting.clone();
    wrong_dep_grant.deployment = dep("dep-other");
    let mut wrong_dep_auth = base;
    wrong_dep_auth.hosting = &wrong_dep_grant;
    assert_eq!(
        verify_responder_grant(&request, &ok_resp, &wrong_dep_auth),
        Err(ResponderGrantRefusal::UnauthorizedHost)
    );
}

#[test]
fn responder_grant_verification_defeats_forged_and_downgraded_epochs() {
    let request = sample_request();
    let hosting = sample_hosting_grant(&request, 200);
    let ok_resp = ResponderIdentity {
        host: request.target.clone(),
        epoch: Some(epoch(5)),
    };
    let unfenced_resp = ResponderIdentity {
        host: request.target.clone(),
        epoch: None,
    };
    let base = ResponderGrantAuthority {
        hosting: &hosting,
        controller: IssuerAuthority::Active { revision: 5 },
        now: AuthorityTime(100),
        evidence_expires_at: AuthorityTime(150),
        authoritative_epoch: Some(epoch(5)),
        expected_epoch: ExpectedEpoch::Exact(epoch(5)),
    };

    // Missing authoritative epoch when expected_epoch != Any.
    for expected in [
        ExpectedEpoch::Exact(epoch(5)),
        ExpectedEpoch::AtLeast(epoch(5)),
    ] {
        let mut missing_local = base.clone();
        missing_local.authoritative_epoch = None;
        missing_local.expected_epoch = expected;
        assert_eq!(
            verify_responder_grant(&request, &ok_resp, &missing_local),
            Err(ResponderGrantRefusal::MissingEpoch)
        );
        assert_eq!(
            verify_denial_responder_grant(&request, &missing_local),
            Err(ResponderGrantRefusal::MissingEpoch)
        );
    }

    // Downgrade-to-unfenced reply rejected when authoritative_epoch is Some even under Any.
    let mut any_fenced = base.clone();
    any_fenced.expected_epoch = ExpectedEpoch::Any;
    assert_eq!(
        verify_responder_grant(&request, &unfenced_resp, &any_fenced),
        Err(ResponderGrantRefusal::MissingEpoch)
    );

    // Authoritative epoch fails expected_epoch.
    for expected in [
        ExpectedEpoch::Exact(epoch(5)),
        ExpectedEpoch::AtLeast(epoch(5)),
    ] {
        let mut stale_local = base.clone();
        stale_local.authoritative_epoch = Some(epoch(4));
        stale_local.expected_epoch = expected;
        assert_eq!(
            verify_responder_grant(&request, &ok_resp, &stale_local),
            Err(ResponderGrantRefusal::EpochMismatch {
                expected,
                offered: epoch(4),
            })
        );
        assert_eq!(
            verify_denial_responder_grant(&request, &stale_local),
            Err(ResponderGrantRefusal::EpochMismatch {
                expected,
                offered: epoch(4),
            })
        );
    }

    // Self-asserted wire epoch forgery rejected under both Exact and Any.
    let forged_high = ResponderIdentity {
        host: request.target.clone(),
        epoch: Some(epoch(6)),
    };
    assert_eq!(
        verify_responder_grant(&request, &forged_high, &base),
        Err(ResponderGrantRefusal::EpochMismatch {
            expected: ExpectedEpoch::Exact(epoch(5)),
            offered: epoch(6),
        })
    );
    assert_eq!(
        verify_responder_grant(&request, &forged_high, &any_fenced),
        Err(ResponderGrantRefusal::EpochMismatch {
            expected: ExpectedEpoch::Exact(epoch(5)),
            offered: epoch(6),
        })
    );
}

#[test]
fn error_display_and_sources_are_static_and_redact_untrusted_text() {
    let secret = "untrusted-secret-payload";
    let malformed = decode_query_directive(secret.as_bytes()).expect_err("malformed json");
    assert!(!malformed.to_string().contains(secret));
    assert!(malformed.source().is_some());

    let bad_id_json = format!(r#"{{"node":"{secret}","runtime":"r","generation":1}}"#);
    let bad_id = decode_responder_grant(bad_id_json.as_bytes()).expect_err("bad id");
    assert!(!bad_id.to_string().contains(secret));
    assert!(bad_id.source().is_some());

    for codec_err in [
        QueryCodecError::ZeroEpoch,
        QueryCodecError::MilestonesRequireCommand,
        QueryCodecError::DuplicatesRequireCommand,
        QueryCodecError::CommandRequiresExactEpoch,
        QueryCodecError::Name {
            field: "responder.runtime",
            cause: IdentityNameError::Empty,
        },
    ] {
        assert_ne!(codec_err.to_string(), "");
        assert!(codec_err.source().is_none());
    }
}

#[test]
fn refusal_and_collection_error_displays_are_non_empty() {
    for refusal in [
        ResponderGrantRefusal::WrongResponder,
        ResponderGrantRefusal::UnauthorizedHost,
        ResponderGrantRefusal::GrantExpired,
        ResponderGrantRefusal::EvidenceExpired,
        ResponderGrantRefusal::StaleControllerRevision,
        ResponderGrantRefusal::MissingEpoch,
        ResponderGrantRefusal::EpochMismatch {
            expected: ExpectedEpoch::Exact(epoch(2)),
            offered: epoch(1),
        },
    ] {
        assert_ne!(refusal.to_string(), "");
        assert!(refusal.source().is_none());
    }

    for refusal in [
        QueryRefusal::UnknownOperation,
        QueryRefusal::MutatingReadForbidden,
        QueryRefusal::MutatingFanOutForbidden,
        QueryRefusal::CommandRequiresExactEpoch,
        QueryRefusal::EmptyFanOutTargets,
        QueryRefusal::TooManyFanOutTargets,
        QueryRefusal::DuplicateFanOutTarget,
    ] {
        assert_ne!(refusal.to_string(), "");
        assert!(refusal.source().is_none());
    }

    for err in [
        QueryCollectionError::ReplyLimitExceeded,
        QueryCollectionError::DuplicateResponder,
        QueryCollectionError::DuplicateTerminalReply,
        QueryCollectionError::DuplicateMilestone,
        QueryCollectionError::MilestoneOutOfOrder,
        QueryCollectionError::UnexpectedMilestone,
    ] {
        assert_ne!(err.to_string(), "");
        assert!(err.source().is_none());
    }
}

#[test]
fn reply_collector_command_bounds_and_sticky_aborted() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let limits_1 = QueryLimits {
        max_replies_per_query: nzu(1),
        ..QueryLimits::standard()
    };

    let mut c = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::FirstAuthoritative,
        limits_1,
    );
    assert_eq!(
        c.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1.clone(),
            output: 7,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        c.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Command(CollectedCommand {
            accepted: None,
            responder: r1.clone(),
            output: 7,
        }))
    );

    let mut c_over = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::RefuseConflict,
        limits_1,
    );
    assert_eq!(
        c_over.observe(ReplyObservation::Refused("first")),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_over.observe(ReplyObservation::Refused("second")),
        CollectorDecision::Abort(QueryCollectionError::ReplyLimitExceeded)
    );
    assert_eq!(
        c_over.finish(StreamTermination::Closed),
        Err(QueryFinishError::Conflict(
            QueryCollectionError::ReplyLimitExceeded
        ))
    );

    let mut c_sticky = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::FirstAuthoritative,
        limits_1,
    );
    assert_eq!(
        c_sticky.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1,
        })),
        CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone)
    );
    assert_eq!(
        c_sticky.observe(ReplyObservation::Refused("ignored")),
        CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone)
    );
    assert_eq!(
        c_sticky.finish(StreamTermination::Closed),
        Err(QueryFinishError::Conflict(
            QueryCollectionError::UnexpectedMilestone
        ))
    );
}

#[test]
fn reply_collector_command_milestones_and_incomplete_stream_conservation() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r1_epoch2 = responder(NODE_A, "rt-1", 1, Some(2));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let limits_2 = QueryLimits {
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    let mut c_ms = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::AcceptedAndCommitted,
        DuplicateResponderPolicy::FirstAuthoritative,
        limits_2,
    );
    assert_eq!(
        c_ms.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1.clone(),
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_ms.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1.clone(),
            output: 9,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        c_ms.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Command(CollectedCommand {
            accepted: Some(AcceptedMilestone {
                responder: r1.clone(),
            }),
            responder: r1.clone(),
            output: 9,
        }))
    );

    // Same-responder mid-call ConflictingVerifiedResponder preserves IncompleteStream!
    let mut c_mid = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::AcceptedAndCommitted,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_mid.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1.clone(),
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_mid.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1.clone(),
            cause: "rotated",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_mid.finish(StreamTermination::DeadlineExpired),
        Err(QueryFinishError::IncompleteStream {
            accepted: AcceptedMilestone {
                responder: r1.clone(),
            },
            termination: StreamTermination::DeadlineExpired,
        })
    );

    for other in [r2, r1_epoch2] {
        let mut c_dup = ReplyCollector::<u64, &'static str>::command(
            MilestoneMode::AcceptedAndCommitted,
            DuplicateResponderPolicy::FirstAuthoritative,
            QueryLimits::standard(),
        );
        assert_eq!(
            c_dup.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
                responder: r1.clone(),
            })),
            CollectorDecision::Continue
        );
        assert_eq!(
            c_dup.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: other,
                output: 1,
            })),
            CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
        );
    }
}

#[test]
fn reply_collector_command_waiting_with_conflict_and_first_authoritative() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));

    // Single stale responder preserves exact first_refusal and unverified_count.
    let mut c_stale = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_stale.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1.clone(),
            cause: "stale-epoch",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_stale.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1.clone(),
            cause: "second-stale",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_stale.finish(StreamTermination::Closed),
        Err(QueryFinishError::NoVerifiedReply {
            first_refusal: Some("stale-epoch"),
            termination: StreamTermination::Closed,
            unverified_count: 2,
        })
    );

    // WaitingWithConflict + Accepted in FinalOnly -> UnexpectedMilestone.
    let mut c_acc = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_acc.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1.clone(),
            cause: "stale",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_acc.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r2.clone(),
        })),
        CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone)
    );

    // WaitingWithConflict + second distinct conflicting responder -> DuplicateResponder.
    let mut c_dup = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_dup.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1.clone(),
            cause: "s1",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_dup.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r2.clone(),
            cause: "s2",
        }),
        CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
    );

    // WaitingWithConflict + Verified: same -> DuplicateTerminalReply, other -> DuplicateResponder.
    for (frame_resp, expected_err) in [
        (r1.clone(), QueryCollectionError::DuplicateTerminalReply),
        (r2, QueryCollectionError::DuplicateResponder),
    ] {
        let mut c_ver = ReplyCollector::<u64, &'static str>::command(
            MilestoneMode::AcceptedAndCommitted,
            DuplicateResponderPolicy::RefuseConflict,
            QueryLimits::standard(),
        );
        assert_eq!(
            c_ver.observe(ReplyObservation::ConflictingVerifiedResponder {
                responder: r1.clone(),
                cause: "stale",
            }),
            CollectorDecision::Continue
        );
        assert_eq!(
            c_ver.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: frame_resp,
                output: 1,
            })),
            CollectorDecision::Abort(expected_err)
        );
    }
}

#[test]
fn reply_collector_command_first_authoritative_ignores_prior_conflict() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));

    let mut c_first = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::FirstAuthoritative,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_first.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r2,
            cause: "wrong-host",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_first.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1.clone(),
            output: 55,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        c_first.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Command(CollectedCommand {
            accepted: None,
            responder: r1,
            output: 55,
        }))
    );
}

#[test]
fn reply_collector_command_ordering_and_terminal_conflict_errors() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));

    let mut c_dup_ms = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::AcceptedAndCommitted,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_dup_ms.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1.clone(),
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_dup_ms.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1.clone(),
        })),
        CollectorDecision::Abort(QueryCollectionError::DuplicateMilestone)
    );

    for (resp, err) in [
        (r1.clone(), QueryCollectionError::MilestoneOutOfOrder),
        (r2.clone(), QueryCollectionError::DuplicateResponder),
    ] {
        let mut c_acc_den = ReplyCollector::<u64, &'static str>::command(
            MilestoneMode::AcceptedAndCommitted,
            DuplicateResponderPolicy::RefuseConflict,
            QueryLimits::standard(),
        );
        assert_eq!(
            c_acc_den.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
                responder: r1.clone(),
            })),
            CollectorDecision::Continue
        );
        assert_eq!(
            c_acc_den.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: resp.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            CollectorDecision::Abort(err)
        );

        let mut c_comm_acc = ReplyCollector::<u64, &'static str>::command(
            MilestoneMode::AcceptedAndCommitted,
            DuplicateResponderPolicy::RefuseConflict,
            QueryLimits::standard(),
        );
        assert_eq!(
            c_comm_acc.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: r1.clone(),
                output: 1,
            })),
            CollectorDecision::Continue
        );
        assert_eq!(
            c_comm_acc.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
                responder: resp,
            })),
            CollectorDecision::Abort(err)
        );
    }

    // Denied settles under RefuseConflict on stream close.
    let mut c_den = ReplyCollector::<u64, &'static str>::command(
        MilestoneMode::FinalOnly,
        DuplicateResponderPolicy::RefuseConflict,
        QueryLimits::standard(),
    );
    assert_eq!(
        c_den.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
            responder: r1.clone(),
            denial: AuthorizationDenial::Forbidden,
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        c_den.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Denied {
            responder: r1,
            denial: AuthorizationDenial::Forbidden,
        })
    );
}

#[test]
fn reply_collector_command_late_conflict_after_terminal_aborts() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));

    for (second, err) in [
        (r1.clone(), QueryCollectionError::DuplicateTerminalReply),
        (r2, QueryCollectionError::DuplicateResponder),
    ] {
        let mut c_after = ReplyCollector::<u64, &'static str>::command(
            MilestoneMode::FinalOnly,
            DuplicateResponderPolicy::RefuseConflict,
            QueryLimits::standard(),
        );
        assert_eq!(
            c_after.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: r1.clone(),
                output: 1,
            })),
            CollectorDecision::Continue
        );
        assert_eq!(
            c_after.observe(ReplyObservation::ConflictingVerifiedResponder {
                responder: second,
                cause: "late-conflict",
            }),
            CollectorDecision::Abort(err)
        );
    }
}

#[test]
fn reply_collector_read_consolidation_modes() {
    let r1_none = responder(NODE_A, "rt-1", 1, None);
    let r1_e1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r1_e2 = responder(NODE_A, "rt-1", 1, Some(2));
    let r2_e1 = responder(NODE_B, "rt-1", 1, Some(1));

    let mut r_acc = ReplyCollector::<u64, &'static str>::read(
        ReadConsolidation::LatestByResponder,
        QueryLimits::standard(),
    );
    assert_eq!(
        r_acc.observe(ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: r1_e1.clone(),
        })),
        CollectorDecision::Abort(QueryCollectionError::UnexpectedMilestone)
    );

    let mut r_first = ReplyCollector::<u64, &'static str>::read(
        ReadConsolidation::FirstVerified,
        QueryLimits::standard(),
    );
    assert_eq!(
        r_first.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1_e1.clone(),
            output: 10,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        r_first.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r2_e1.clone(),
            output: 20,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        r_first.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Read(CollectedRead {
            replies: vec![ResponderReply {
                responder: r1_e1.clone(),
                output: 10,
            }],
            completeness: CollectionCompleteness::Complete,
        }))
    );

    let mut r_latest = ReplyCollector::<u64, &'static str>::read(
        ReadConsolidation::LatestByResponder,
        QueryLimits::standard(),
    );
    for (resp, out) in [
        (r1_none, 1),
        (r1_e1.clone(), 2),
        (r1_e1.clone(), 3),
        (r1_e2.clone(), 4),
        (r1_e1.clone(), 99),
        (r2_e1.clone(), 5),
    ] {
        assert_eq!(
            r_latest.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: resp,
                output: out,
            })),
            CollectorDecision::Continue
        );
    }
    assert_eq!(
        r_latest.finish(StreamTermination::DeadlineExpired),
        Ok(CollectedQuery::Read(CollectedRead {
            replies: vec![
                ResponderReply {
                    responder: r1_e2,
                    output: 4,
                },
                ResponderReply {
                    responder: r2_e1,
                    output: 5,
                },
            ],
            completeness: CollectionCompleteness::DeadlineExpired,
        }))
    );
}

#[test]
fn reply_collector_read_none_consolidation_preserves_all_replies() {
    let r1_e1 = responder(NODE_A, "rt-1", 1, Some(1));
    let mut r_all =
        ReplyCollector::<u64, &'static str>::read(ReadConsolidation::None, QueryLimits::standard());
    assert_eq!(
        r_all.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1_e1.clone(),
            output: 1,
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        r_all.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
            responder: r1_e1.clone(),
            output: 2,
        })),
        CollectorDecision::Continue
    );
    assert_eq!(
        r_all.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Read(CollectedRead {
            replies: vec![
                ResponderReply {
                    responder: r1_e1.clone(),
                    output: 1,
                },
                ResponderReply {
                    responder: r1_e1,
                    output: 2,
                },
            ],
            completeness: CollectionCompleteness::Complete,
        }))
    );
}

#[test]
fn reply_collector_read_denials_conflicts_and_empty_refusal() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-1", 1, Some(1));

    for (mode, expected_first) in [
        (
            ReadConsolidation::FirstVerified,
            CollectorDecision::SettleNow,
        ),
        (
            ReadConsolidation::LatestByResponder,
            CollectorDecision::Continue,
        ),
        (ReadConsolidation::None, CollectorDecision::Continue),
    ] {
        let mut c_then_d = ReplyCollector::<u64, &'static str>::read(mode, QueryLimits::standard());
        assert_eq!(
            c_then_d.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: r1.clone(),
                output: 1,
            })),
            expected_first
        );
        assert_eq!(
            c_then_d.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r1.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );

        let mut d_then_c = ReplyCollector::<u64, &'static str>::read(mode, QueryLimits::standard());
        assert_eq!(
            d_then_c.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r1.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            expected_first
        );
        assert_eq!(
            d_then_c.observe(ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: r1.clone(),
                output: 1,
            })),
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );

        let mut d_then_d = ReplyCollector::<u64, &'static str>::read(mode, QueryLimits::standard());
        assert_eq!(
            d_then_d.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r1.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            expected_first
        );
        assert_eq!(
            d_then_d.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r1.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );

        let mut d_other = ReplyCollector::<u64, &'static str>::read(mode, QueryLimits::standard());
        assert_eq!(
            d_other.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r1.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            expected_first
        );
        assert_eq!(
            d_other.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
                responder: r2.clone(),
                denial: AuthorizationDenial::Forbidden,
            })),
            CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
        );
    }
}

#[test]
fn reply_collector_read_settled_denial_and_empty_first_refusal() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));

    let mut r_den = ReplyCollector::<u64, &'static str>::read(
        ReadConsolidation::FirstVerified,
        QueryLimits::standard(),
    );
    assert_eq!(
        r_den.observe(ReplyObservation::Verified(VerifiedReplyFrame::Denied {
            responder: r1.clone(),
            denial: AuthorizationDenial::Forbidden,
        })),
        CollectorDecision::SettleNow
    );
    assert_eq!(
        r_den.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Denied {
            responder: r1.clone(),
            denial: AuthorizationDenial::Forbidden,
        })
    );

    let mut r_empty = ReplyCollector::<u64, &'static str>::read(
        ReadConsolidation::LatestByResponder,
        QueryLimits::standard(),
    );
    assert_eq!(
        r_empty.observe(ReplyObservation::ConflictingVerifiedResponder {
            responder: r1,
            cause: "first-conflict",
        }),
        CollectorDecision::Continue
    );
    assert_eq!(
        r_empty.observe(ReplyObservation::Refused("second-refusal")),
        CollectorDecision::Continue
    );
    assert_eq!(
        r_empty.finish(StreamTermination::DeadlineExpired),
        Err(QueryFinishError::NoVerifiedReply {
            first_refusal: Some("first-conflict"),
            termination: StreamTermination::DeadlineExpired,
            unverified_count: 2,
        })
    );
}

#[test]
fn fan_out_collector_first_verified_mode_and_denial_isolation() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let r3 = responder(NODE_C, "rt-3", 1, Some(1));
    let limits_2 = QueryLimits {
        max_fan_out_responders: nzu(2),
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    let mut fv = FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    for peer in [r1.clone(), r2.clone(), r3.clone()] {
        assert_eq!(
            fv.ingest(
                PeerFanOutOutcome::Denied(ResponderDenial {
                    responder: peer,
                    denial: AuthorizationDenial::Forbidden,
                }),
                2
            ),
            FanOutDecision::Continue
        );
    }
    assert_eq!(
        fv.ingest(PeerFanOutOutcome::Replied(vec![]), 2),
        FanOutDecision::Continue
    );
    assert_eq!(
        fv.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1.clone(),
                output: 101,
            }]),
            1
        ),
        FanOutDecision::SettleNow
    );
    assert_eq!(
        fv.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r3,
                output: 303,
            }]),
            0
        ),
        FanOutDecision::SettleNow
    );
    assert_eq!(
        fv.finish(StreamTermination::Closed),
        CollectedFanOut {
            replies: vec![ResponderReply {
                responder: r1.clone(),
                output: 101,
            }],
            denials: vec![ResponderDenial {
                responder: r2,
                denial: AuthorizationDenial::Forbidden,
            }],
            completeness: CollectionCompleteness::ResponderBoundReached,
        }
    );

    let mut fv_done =
        FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    assert_eq!(
        fv_done.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1.clone(),
                output: 7,
            }]),
            0
        ),
        FanOutDecision::SettleNow
    );
    assert_eq!(
        fv_done.finish(StreamTermination::Closed),
        CollectedFanOut {
            replies: vec![ResponderReply {
                responder: r1.clone(),
                output: 7,
            }],
            denials: vec![],
            completeness: CollectionCompleteness::Complete,
        }
    );

    // FirstVerified with remaining_peers = 1 immediately finishes ResponderBoundReached.
    let mut fv_rem =
        FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    assert_eq!(
        fv_rem.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1,
                output: 8,
            }]),
            1
        ),
        FanOutDecision::SettleNow
    );
    assert_eq!(
        fv_rem.finish(StreamTermination::Closed).completeness,
        CollectionCompleteness::ResponderBoundReached
    );
}

#[test]
fn fan_out_collector_first_verified_overflow_denials_and_trailing_replies_mark_bound_reached() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let r3 = responder(NODE_C, "rt-3", 1, Some(1));
    let limits_2 = QueryLimits {
        max_fan_out_responders: nzu(2),
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    // Duplicate denial for r1 + distinct denial for r2 fills cap cleanly without BoundReached.
    let mut fv_exact_den =
        FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    for peer in [r1.clone(), r1.clone(), r2.clone()] {
        assert_eq!(
            fv_exact_den.ingest(
                PeerFanOutOutcome::Denied(ResponderDenial {
                    responder: peer,
                    denial: AuthorizationDenial::Forbidden,
                }),
                0
            ),
            FanOutDecision::Continue
        );
    }
    let exact_den_out = fv_exact_den.finish(StreamTermination::Closed);
    assert_eq!(exact_den_out.denials.len(), 2);
    assert_eq!(exact_den_out.completeness, CollectionCompleteness::Complete);

    // A 3rd distinct denial overflows max_fan_out_responders -> ResponderBoundReached (and still Continue).
    let mut fv_over_den =
        FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    for peer in [r1.clone(), r2.clone(), r3] {
        assert_eq!(
            fv_over_den.ingest(
                PeerFanOutOutcome::Denied(ResponderDenial {
                    responder: peer,
                    denial: AuthorizationDenial::Forbidden,
                }),
                0
            ),
            FanOutDecision::Continue
        );
    }
    let over_den_out = fv_over_den.finish(StreamTermination::Closed);
    assert_eq!(over_den_out.denials.len(), 2);
    assert_eq!(
        over_den_out.completeness,
        CollectionCompleteness::ResponderBoundReached
    );

    // Trailing reply dropped in Replied(vec![r1, r2]) with remaining_peers = 0 -> ResponderBoundReached.
    let mut fv_trailing =
        FanOutCollector::<u64>::new(ReadConsolidation::FirstVerified, nzu(1), limits_2);
    assert_eq!(
        fv_trailing.ingest(
            PeerFanOutOutcome::Replied(vec![
                ResponderReply {
                    responder: r1,
                    output: 1,
                },
                ResponderReply {
                    responder: r2,
                    output: 2,
                },
            ]),
            0
        ),
        FanOutDecision::SettleNow
    );
    let trailing_out = fv_trailing.finish(StreamTermination::Closed);
    assert_eq!(trailing_out.replies.len(), 1);
    assert_eq!(
        trailing_out.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
}

#[test]
fn fan_out_collector_bounded_caps_and_completeness_classification() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let r3 = responder(NODE_C, "rt-3", 1, Some(1));
    let limits_2 = QueryLimits {
        max_fan_out_responders: nzu(2),
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    // Clean 3-of-3 with remaining_peers = 0 -> Complete!
    let mut b_exact = FanOutCollector::<u64>::new(
        ReadConsolidation::LatestByResponder,
        nzu(3),
        QueryLimits::standard(),
    );
    for (resp, out, rem) in [(r1.clone(), 1, 2), (r2.clone(), 2, 1), (r3.clone(), 3, 0)] {
        assert_eq!(
            b_exact.ingest(
                PeerFanOutOutcome::Replied(vec![ResponderReply {
                    responder: resp,
                    output: out,
                }]),
                rem
            ),
            FanOutDecision::Continue
        );
    }
    let exact_out = b_exact.finish(StreamTermination::Closed);
    assert_eq!(exact_out.replies.len(), 3);
    assert_eq!(exact_out.completeness, CollectionCompleteness::Complete);

    // effective_cap = min(max_responders, limits.max_fan_out_responders) with remaining_peers > 0 -> BoundReached!
    let mut b_limit =
        FanOutCollector::<u64>::new(ReadConsolidation::LatestByResponder, nzu(10), limits_2);
    assert_eq!(
        b_limit.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1.clone(),
                output: 1,
            }]),
            2
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_limit.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r2.clone(),
                output: 2,
            }]),
            1
        ),
        FanOutDecision::SettleNow
    );
    // Sticky BoundReached: post-SettleNow calls neither mutate settled slots nor revert to Continue.
    assert_eq!(
        b_limit.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1.clone(),
                output: 999,
            }]),
            0
        ),
        FanOutDecision::SettleNow
    );
    let limit_out = b_limit.finish(StreamTermination::DeadlineExpired);
    assert_eq!(
        limit_out.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
    assert_eq!(limit_out.replies[0].output, 1);
}

#[test]
fn fan_out_collector_preserve_all_enforces_per_responder_and_distinct_bounds() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let r3 = responder(NODE_C, "rt-3", 1, Some(1));
    let limits_2 = QueryLimits {
        max_fan_out_responders: nzu(2),
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    let mut b_over = FanOutCollector::<u64>::new(ReadConsolidation::None, nzu(2), limits_2);
    assert_eq!(
        b_over.ingest(
            PeerFanOutOutcome::Replied(vec![
                ResponderReply {
                    responder: r1.clone(),
                    output: 1,
                },
                ResponderReply {
                    responder: r1.clone(),
                    output: 2,
                },
                ResponderReply {
                    responder: r1.clone(),
                    output: 3,
                },
                ResponderReply {
                    responder: r2.clone(),
                    output: 4,
                },
                ResponderReply {
                    responder: r3,
                    output: 5,
                },
            ]),
            0
        ),
        FanOutDecision::SettleNow
    );
    let over_out = b_over.finish(StreamTermination::Closed);
    assert_eq!(
        over_out.completeness,
        CollectionCompleteness::ResponderBoundReached
    );
    assert_eq!(over_out.replies.len(), 3);
}

#[test]
fn fan_out_collector_bounded_overflow_via_denied_marks_bound_reached() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));
    let r4 = responder(NODE_D, "rt-4", 1, Some(1));
    let limits_2 = QueryLimits {
        max_fan_out_responders: nzu(2),
        max_replies_per_query: nzu(2),
        ..QueryLimits::standard()
    };

    let mut b_over_den = FanOutCollector::<u64>::new(ReadConsolidation::None, nzu(2), limits_2);
    assert_eq!(
        b_over_den.ingest(
            PeerFanOutOutcome::Denied(ResponderDenial {
                responder: r1,
                denial: AuthorizationDenial::Forbidden,
            }),
            0
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_over_den.ingest(
            PeerFanOutOutcome::Denied(ResponderDenial {
                responder: r2,
                denial: AuthorizationDenial::Forbidden,
            }),
            0
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_over_den.ingest(
            PeerFanOutOutcome::Denied(ResponderDenial {
                responder: r4,
                denial: AuthorizationDenial::Forbidden,
            }),
            0
        ),
        FanOutDecision::SettleNow
    );
    assert_eq!(
        b_over_den.finish(StreamTermination::Closed).completeness,
        CollectionCompleteness::ResponderBoundReached
    );
}

#[test]
fn fan_out_collector_first_settled_slot_kind_and_epoch_ordering() {
    let r1 = responder(NODE_A, "rt-1", 1, Some(1));
    let r1_e2 = responder(NODE_A, "rt-1", 1, Some(2));
    let r2 = responder(NODE_B, "rt-2", 1, Some(1));

    let mut b_conflict = FanOutCollector::<u64>::new(
        ReadConsolidation::LatestByResponder,
        nzu(4),
        QueryLimits::standard(),
    );
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1_e2.clone(),
                output: 20,
            }]),
            0
        ),
        FanOutDecision::Continue
    );
    // Older epoch and later Denied for r1 are ignored.
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1.clone(),
                output: 10,
            }]),
            0
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Denied(ResponderDenial {
                responder: r1,
                denial: AuthorizationDenial::Forbidden,
            }),
            0
        ),
        FanOutDecision::Continue
    );
    // Equal epoch for r1 replaces (last-observed-wins).
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r1_e2.clone(),
                output: 21,
            }]),
            0
        ),
        FanOutDecision::Continue
    );
    // Denied first for r2, then Replied for r2 is ignored.
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Denied(ResponderDenial {
                responder: r2.clone(),
                denial: AuthorizationDenial::Forbidden,
            }),
            0
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_conflict.ingest(
            PeerFanOutOutcome::Replied(vec![ResponderReply {
                responder: r2.clone(),
                output: 99,
            }]),
            0
        ),
        FanOutDecision::Continue
    );
    assert_eq!(
        b_conflict.finish(StreamTermination::DeadlineExpired),
        CollectedFanOut {
            replies: vec![ResponderReply {
                responder: r1_e2,
                output: 21,
            }],
            denials: vec![ResponderDenial {
                responder: r2,
                denial: AuthorizationDenial::Forbidden,
            }],
            completeness: CollectionCompleteness::DeadlineExpired,
        }
    );
}

#[derive(Clone, Debug)]
enum ArbCommandObs {
    Accepted(u8, Option<u8>),
    Committed(u8, Option<u8>, u16),
    Denied(u8, Option<u8>),
    Conflicting(u8, Option<u8>, u16),
    Refused(u16),
}

fn arb_responder(idx: u8, ep: Option<u8>) -> ResponderIdentity {
    let node = match idx % 4 {
        0 => NODE_A,
        1 => NODE_B,
        2 => NODE_C,
        _ => NODE_D,
    };
    responder(
        node,
        "rt-prop",
        u64::from(idx / 4),
        ep.map(|v| u64::from(v) + 1),
    )
}

fn arb_obs_strategy() -> impl Strategy<Value = ArbCommandObs> {
    prop_oneof![
        (0u8..6, prop::option::of(0u8..3)).prop_map(|(i, e)| ArbCommandObs::Accepted(i, e)),
        (0u8..6, prop::option::of(0u8..3), any::<u16>())
            .prop_map(|(i, e, o)| ArbCommandObs::Committed(i, e, o)),
        (0u8..6, prop::option::of(0u8..3)).prop_map(|(i, e)| ArbCommandObs::Denied(i, e)),
        (0u8..6, prop::option::of(0u8..3), any::<u16>())
            .prop_map(|(i, e, c)| ArbCommandObs::Conflicting(i, e, c)),
        any::<u16>().prop_map(ArbCommandObs::Refused),
    ]
}

fn to_reply_observation(obs: &ArbCommandObs) -> ReplyObservation<u16, u16> {
    match *obs {
        ArbCommandObs::Accepted(i, e) => ReplyObservation::Verified(VerifiedReplyFrame::Accepted {
            responder: arb_responder(i, e),
        }),
        ArbCommandObs::Committed(i, e, o) => {
            ReplyObservation::Verified(VerifiedReplyFrame::Committed {
                responder: arb_responder(i, e),
                output: o,
            })
        }
        ArbCommandObs::Denied(i, e) => ReplyObservation::Verified(VerifiedReplyFrame::Denied {
            responder: arb_responder(i, e),
            denial: AuthorizationDenial::Forbidden,
        }),
        ArbCommandObs::Conflicting(i, e, c) => ReplyObservation::ConflictingVerifiedResponder {
            responder: arb_responder(i, e),
            cause: c,
        },
        ArbCommandObs::Refused(c) => ReplyObservation::Refused(c),
    }
}

#[derive(Clone, Debug)]
enum ArbFanOutStep {
    Replied(Vec<(u8, Option<u8>, u16)>, usize),
    Denied(u8, Option<u8>, usize),
}

fn arb_fan_out_step() -> impl Strategy<Value = ArbFanOutStep> {
    prop_oneof![
        (
            prop::collection::vec((0u8..6, prop::option::of(0u8..4), any::<u16>()), 0..4),
            0usize..3
        )
            .prop_map(|(items, rem)| ArbFanOutStep::Replied(items, rem)),
        (0u8..6, prop::option::of(0u8..4), 0usize..3)
            .prop_map(|(i, e, rem)| ArbFanOutStep::Denied(i, e, rem)),
    ]
}

proptest! {
    #[test]
    fn query_wire_directives_and_responder_grants_round_trip_under_json_bounds(
        kind_tag in 0u8..3,
        use_milestones in any::<bool>(),
        refuse_conflict in any::<bool>(),
        epoch_kind in 0u8..3,
        epoch_val in 1u64..1000,
        generation in any::<u64>(),
        grant_epoch in prop::option::of(1u64..1000),
    ) {
        let ep = epoch(epoch_val);
        let expected = match epoch_kind {
            0 => ExpectedEpoch::Any,
            1 => ExpectedEpoch::Exact(ep),
            _ => ExpectedEpoch::AtLeast(ep),
        };
        let directive = match kind_tag {
            0 => QueryWireDirective::Command {
                milestones: if use_milestones {
                    MilestoneMode::AcceptedAndCommitted
                } else {
                    MilestoneMode::FinalOnly
                },
                duplicates: if refuse_conflict {
                    DuplicateResponderPolicy::RefuseConflict
                } else {
                    DuplicateResponderPolicy::FirstAuthoritative
                },
                expected_epoch: if epoch_kind == 0 {
                    CommandExpectedEpoch::Any
                } else {
                    CommandExpectedEpoch::Exact(ep)
                },
            },
            1 => QueryWireDirective::Read { expected_epoch: expected },
            _ => QueryWireDirective::FanOutRead { expected_epoch: expected },
        };
        let encoded = encode_query_directive(directive).expect("encodes directive");
        prop_assert!(json::check(&encoded, b"p", &json::Limits::standard()).is_ok());
        prop_assert_eq!(decode_query_directive(&encoded).expect("decodes directive"), directive);

        let resp = ResponderIdentity {
            host: host(NODE_A, "rt-prop", generation),
            epoch: grant_epoch.map(epoch),
        };
        let encoded_resp = encode_responder_grant(&resp).expect("encodes grant");
        prop_assert!(json::check(&encoded_resp, b"p", &json::Limits::standard()).is_ok());
        prop_assert_eq!(decode_responder_grant(&encoded_resp).expect("decodes grant"), resp);
    }

    #[test]
    fn reply_collector_command_fsm_preserves_invariants_over_arbitrary_sequences(
        use_milestones in any::<bool>(),
        refuse_conflict in any::<bool>(),
        max_replies in 1usize..8,
        deadline_expired in any::<bool>(),
        steps in prop::collection::vec(arb_obs_strategy(), 0..12),
    ) {
        let milestones = if use_milestones {
            MilestoneMode::AcceptedAndCommitted
        } else {
            MilestoneMode::FinalOnly
        };
        let duplicates = if refuse_conflict {
            DuplicateResponderPolicy::RefuseConflict
        } else {
            DuplicateResponderPolicy::FirstAuthoritative
        };
        let limits = QueryLimits {
            max_replies_per_query: nzu(max_replies),
            ..QueryLimits::standard()
        };
        let termination = if deadline_expired {
            StreamTermination::DeadlineExpired
        } else {
            StreamTermination::Closed
        };

        let mut collector = ReplyCollector::<u16, u16>::command(milestones, duplicates, limits);
        let mut first_abort: Option<QueryCollectionError> = None;
        let mut expected_first_refusal: Option<u16> = None;
        let mut settled_terminal = false;
        let mut accepted_seen: Option<ResponderIdentity> = None;

        for (idx, step) in steps.iter().enumerate() {
            let obs = to_reply_observation(step);
            let decision = collector.observe(obs);

            if let Some(prev_err) = first_abort {
                prop_assert_eq!(decision, CollectorDecision::Abort(prev_err));
                continue;
            }
            if idx >= max_replies {
                prop_assert_eq!(
                    decision,
                    CollectorDecision::Abort(QueryCollectionError::ReplyLimitExceeded)
                );
                first_abort = Some(QueryCollectionError::ReplyLimitExceeded);
                continue;
            }

            match decision {
                CollectorDecision::Abort(err) => {
                    first_abort = Some(err);
                }
                CollectorDecision::SettleNow => {
                    prop_assert_eq!(duplicates, DuplicateResponderPolicy::FirstAuthoritative);
                    settled_terminal = true;
                }
                CollectorDecision::Continue => match step {
                    ArbCommandObs::Refused(c) => {
                        expected_first_refusal.get_or_insert(*c);
                    }
                    ArbCommandObs::Conflicting(_, _, c) => {
                        if accepted_seen.is_none() {
                            expected_first_refusal.get_or_insert(*c);
                        }
                    }
                    ArbCommandObs::Accepted(i, e) => {
                        prop_assert_eq!(milestones, MilestoneMode::AcceptedAndCommitted);
                        accepted_seen = Some(arb_responder(*i, *e));
                    }
                    ArbCommandObs::Committed(_, _, _) | ArbCommandObs::Denied(_, _) => {
                        prop_assert_eq!(duplicates, DuplicateResponderPolicy::RefuseConflict);
                        settled_terminal = true;
                    }
                },
            }
        }

        let finished = collector.finish(termination);
        if let Some(err) = first_abort {
            prop_assert_eq!(finished, Err(QueryFinishError::Conflict(err)));
        } else if settled_terminal {
            match finished {
                Ok(CollectedQuery::Command(cmd)) => {
                    prop_assert_eq!(
                        cmd.accepted.as_ref().map(|acc| acc.responder.clone()),
                        accepted_seen
                    );
                    if let Some(acc) = cmd.accepted {
                        prop_assert_eq!(acc.responder, cmd.responder);
                    }
                }
                Ok(CollectedQuery::Denied { .. }) => {
                    prop_assert!(accepted_seen.is_none());
                }
                other => prop_assert!(false, "unexpected settled command finish: {other:?}"),
            }
        } else if let Some(acc_resp) = accepted_seen {
            prop_assert_eq!(
                finished,
                Err(QueryFinishError::IncompleteStream {
                    accepted: AcceptedMilestone { responder: acc_resp },
                    termination,
                })
            );
        } else {
            match finished {
                Err(QueryFinishError::NoVerifiedReply {
                    first_refusal,
                    termination: fin_term,
                    ..
                }) => {
                    prop_assert_eq!(first_refusal, expected_first_refusal);
                    prop_assert_eq!(fin_term, termination);
                }
                other => prop_assert!(false, "unexpected waiting command finish: {other:?}"),
            }
        }
    }

    #[test]
    fn reply_collector_read_fsm_preserves_invariants_over_arbitrary_sequences(
        mode_tag in 0u8..3,
        max_replies in 1usize..8,
        deadline_expired in any::<bool>(),
        steps in prop::collection::vec(arb_obs_strategy(), 0..12),
    ) {
        let consolidation = match mode_tag {
            0 => ReadConsolidation::None,
            1 => ReadConsolidation::LatestByResponder,
            _ => ReadConsolidation::FirstVerified,
        };
        let limits = QueryLimits {
            max_replies_per_query: nzu(max_replies),
            ..QueryLimits::standard()
        };
        let termination = if deadline_expired {
            StreamTermination::DeadlineExpired
        } else {
            StreamTermination::Closed
        };

        let mut collector = ReplyCollector::<u16, u16>::read(consolidation, limits);
        let mut first_abort: Option<QueryCollectionError> = None;
        let mut expected_first_refusal: Option<u16> = None;
        let mut verified_commits = 0usize;
        let mut verified_denials = 0usize;

        for (idx, step) in steps.iter().enumerate() {
            let decision = collector.observe(to_reply_observation(step));
            if let Some(prev_err) = first_abort {
                prop_assert_eq!(decision, CollectorDecision::Abort(prev_err));
                continue;
            }
            if idx >= max_replies {
                prop_assert_eq!(
                    decision,
                    CollectorDecision::Abort(QueryCollectionError::ReplyLimitExceeded)
                );
                first_abort = Some(QueryCollectionError::ReplyLimitExceeded);
                continue;
            }
            match decision {
                CollectorDecision::Abort(err) => first_abort = Some(err),
                CollectorDecision::SettleNow => {
                    prop_assert_eq!(consolidation, ReadConsolidation::FirstVerified);
                    match step {
                        ArbCommandObs::Committed(_, _, _) => verified_commits += 1,
                        ArbCommandObs::Denied(_, _) => verified_denials += 1,
                        _ => prop_assert!(false, "unexpected SettleNow on {step:?}"),
                    }
                }
                CollectorDecision::Continue => match step {
                    ArbCommandObs::Refused(c) | ArbCommandObs::Conflicting(_, _, c) => {
                        expected_first_refusal.get_or_insert(*c);
                    }
                    ArbCommandObs::Committed(_, _, _) => verified_commits += 1,
                    ArbCommandObs::Denied(_, _) => verified_denials += 1,
                    ArbCommandObs::Accepted(_, _) => {
                        prop_assert!(false, "Read must never Continue on Accepted");
                    }
                },
            }
        }

        let finished = collector.finish(termination);
        if let Some(err) = first_abort {
            prop_assert_eq!(finished, Err(QueryFinishError::Conflict(err)));
        } else if verified_denials > 0 {
            let is_denied = matches!(finished, Ok(CollectedQuery::Denied { .. }));
            prop_assert!(is_denied);
        } else if verified_commits > 0 {
            match finished {
                Ok(CollectedQuery::Read(read)) => {
                    prop_assert!(!read.replies.is_empty());
                    prop_assert!(read.replies.len() <= max_replies);
                    if consolidation == ReadConsolidation::FirstVerified {
                        prop_assert_eq!(read.replies.len(), 1);
                    }
                    let expected_comp = match termination {
                        StreamTermination::Closed => CollectionCompleteness::Complete,
                        StreamTermination::DeadlineExpired => {
                            CollectionCompleteness::DeadlineExpired
                        }
                    };
                    prop_assert_eq!(read.completeness, expected_comp);
                }
                other => prop_assert!(false, "expected Read result, got {other:?}"),
            }
        } else {
            match finished {
                Err(QueryFinishError::NoVerifiedReply { first_refusal, .. }) => {
                    prop_assert_eq!(first_refusal, expected_first_refusal);
                }
                other => prop_assert!(false, "expected NoVerifiedReply, got {other:?}"),
            }
        }
    }

    #[test]
    fn fan_out_collector_fsm_preserves_bounds_and_disjoint_reply_denial_keys(
        mode_tag in 0u8..3,
        max_responders in 1usize..5,
        limit_responders in 1usize..5,
        max_replies in 1usize..4,
        deadline_expired in any::<bool>(),
        steps in prop::collection::vec(arb_fan_out_step(), 0..10),
    ) {
        let consolidation = match mode_tag {
            0 => ReadConsolidation::None,
            1 => ReadConsolidation::LatestByResponder,
            _ => ReadConsolidation::FirstVerified,
        };
        let limits = QueryLimits {
            max_replies_per_query: nzu(max_replies),
            max_fan_out_responders: nzu(limit_responders),
            ..QueryLimits::standard()
        };
        let effective_cap = max_responders.min(limit_responders);
        let termination = if deadline_expired {
            StreamTermination::DeadlineExpired
        } else {
            StreamTermination::Closed
        };

        let mut collector = FanOutCollector::<u16>::new(consolidation, nzu(max_responders), limits);
        let mut saw_settle = false;
        for step in steps {
            let (outcome, remaining) = match step {
                ArbFanOutStep::Replied(items, rem) => (
                    PeerFanOutOutcome::Replied(
                        items
                            .into_iter()
                            .map(|(i, e, o)| ResponderReply {
                                responder: arb_responder(i, e),
                                output: o,
                            })
                            .collect(),
                    ),
                    rem,
                ),
                ArbFanOutStep::Denied(i, e, rem) => (
                    PeerFanOutOutcome::Denied(ResponderDenial {
                        responder: arb_responder(i, e),
                        denial: AuthorizationDenial::Forbidden,
                    }),
                    rem,
                ),
            };
            let decision = collector.ingest(outcome, remaining);
            if saw_settle {
                prop_assert_eq!(decision, FanOutDecision::SettleNow);
            } else if decision == FanOutDecision::SettleNow {
                saw_settle = true;
            }
        }

        let collected = collector.finish(termination);
        let mut reply_counts: BTreeMap<ResponderKey, usize> = BTreeMap::new();
        for reply in &collected.replies {
            *reply_counts.entry(reply.responder.key()).or_insert(0) += 1;
        }
        let denial_keys: Vec<ResponderKey> = collected
            .denials
            .iter()
            .map(|d| d.responder.key())
            .collect();

        for dk in &denial_keys {
            prop_assert!(!reply_counts.contains_key(dk));
        }

        match consolidation {
            ReadConsolidation::FirstVerified => {
                prop_assert!(collected.replies.len() <= 1);
                prop_assert!(collected.denials.len() <= limit_responders);
                if saw_settle {
                    prop_assert_eq!(collected.replies.len(), 1);
                }
            }
            ReadConsolidation::LatestByResponder => {
                prop_assert!(reply_counts.len() + denial_keys.len() <= effective_cap);
                for count in reply_counts.values() {
                    prop_assert_eq!(*count, 1);
                }
            }
            ReadConsolidation::None => {
                prop_assert!(reply_counts.len() + denial_keys.len() <= effective_cap);
                for count in reply_counts.values() {
                    prop_assert!(*count <= max_replies);
                }
            }
        }

        if collected.completeness != CollectionCompleteness::ResponderBoundReached {
            let expected_comp = match termination {
                StreamTermination::Closed => CollectionCompleteness::Complete,
                StreamTermination::DeadlineExpired => CollectionCompleteness::DeadlineExpired,
            };
            prop_assert_eq!(collected.completeness, expected_comp);
        }
    }
}
