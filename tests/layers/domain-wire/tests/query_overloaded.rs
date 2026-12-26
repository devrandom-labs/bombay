//! The `Overloaded` terminal reply: a verified responder proves it shed a
//! query before any method ran (`QUERY-03`, `QUERY-06`).

use std::num::NonZeroU64;

use bombay_domain_auth::{ActorHost, AuthorizationDenial, NodeAid, RuntimeSessionId};
use bombay_domain_wire::json;
use bombay_domain_wire::query::{
    AcceptedMilestone, CollectedQuery, CollectorDecision, DecodedReplyFrame,
    DuplicateResponderPolicy, MilestoneMode, OverloadedReplyFrame, OwnershipEpoch, QueryCodecError,
    QueryCollectionError, QueryFinishError, QueryLimits, ReadConsolidation, ReplyCollector,
    ReplyObservation, ResponderIdentity, StreamTermination, VerifiedReplyFrame, decode_reply_frame,
};
use serde::{Deserialize, Serialize};

const NODE_A: &str = "EG5vZGUtYQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const NODE_B: &str = "EG5vZGUtYgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

type Collector = ReplyCollector<u64, &'static str>;
type Frame = VerifiedReplyFrame<u64>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StubBinding {
    sequence: u64,
}

fn responder(node: &str) -> ResponderIdentity {
    ResponderIdentity {
        host: ActorHost {
            node: node.parse::<NodeAid>().expect("valid test node AID"),
            runtime: RuntimeSessionId::try_from(Box::from("rt-host")).expect("valid runtime"),
            generation: 7,
        },
        epoch: Some(OwnershipEpoch::new(
            NonZeroU64::new(3).expect("non-zero epoch"),
        )),
    }
}

fn command(milestones: MilestoneMode, duplicates: DuplicateResponderPolicy) -> Collector {
    Collector::command(milestones, duplicates, QueryLimits::standard())
}

fn streaming(duplicates: DuplicateResponderPolicy) -> Collector {
    command(MilestoneMode::AcceptedAndCommitted, duplicates)
}

fn observe(collector: &mut Collector, frame: Frame) -> CollectorDecision {
    collector.observe(ReplyObservation::Verified(frame))
}

fn accepted(node: &str) -> Frame {
    VerifiedReplyFrame::Accepted {
        responder: responder(node),
    }
}

fn committed(node: &str) -> Frame {
    VerifiedReplyFrame::Committed {
        responder: responder(node),
        output: 5,
    }
}

fn denied(node: &str) -> Frame {
    VerifiedReplyFrame::Denied {
        responder: responder(node),
        denial: AuthorizationDenial::Forbidden,
    }
}

fn overloaded(node: &str) -> Frame {
    VerifiedReplyFrame::Overloaded {
        responder: responder(node),
    }
}

#[test]
fn the_overloaded_frame_has_one_fixed_vector_and_never_carries_an_output() {
    let binding = StubBinding { sequence: 42 };
    let bytes = serde_json::to_vec(&OverloadedReplyFrame::new(binding, &responder(NODE_A)))
        .expect("the overloaded frame encodes");
    let expected = format!(
        r#"{{"bombay":{{"sequence":42}},"milestone":"overloaded","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":3}}}}"#
    );
    assert_eq!(bytes, expected.as_bytes());
    json::check(&bytes, b"proof", &json::Limits::standard()).expect("passes json::check");
    assert_eq!(
        decode_reply_frame::<StubBinding, Option<u64>>(&bytes).expect("decodes overloaded"),
        DecodedReplyFrame::Overloaded {
            bombay: binding,
            responder: responder(NODE_A),
        }
    );

    let with_output = format!(
        r#"{{"bombay":{{"sequence":42}},"milestone":"overloaded","responder":{{"node":"{NODE_A}","runtime":"rt-host","generation":7,"epoch":3}},"output":1}}"#
    );
    assert!(matches!(
        decode_reply_frame::<StubBinding, u64>(with_output.as_bytes()),
        Err(QueryCodecError::Malformed(_))
    ));
    let without_responder = r#"{"bombay":{"sequence":42},"milestone":"overloaded"}"#;
    assert!(matches!(
        decode_reply_frame::<StubBinding, u64>(without_responder.as_bytes()),
        Err(QueryCodecError::Malformed(_))
    ));
}

#[test]
fn a_waiting_command_settles_overloaded() {
    for (duplicates, decision) in [
        (
            DuplicateResponderPolicy::FirstAuthoritative,
            CollectorDecision::SettleNow,
        ),
        (
            DuplicateResponderPolicy::RefuseConflict,
            CollectorDecision::Continue,
        ),
    ] {
        let mut collector = command(MilestoneMode::FinalOnly, duplicates);
        let observed = observe(&mut collector, overloaded(NODE_A));
        assert_eq!(observed, decision);
        assert_eq!(
            collector.finish(StreamTermination::Closed),
            Ok(CollectedQuery::Overloaded {
                accepted: None,
                responder: responder(NODE_A),
            })
        );
    }
}

#[test]
fn an_accepted_command_settles_overloaded_by_the_same_responder() {
    let mut collector = streaming(DuplicateResponderPolicy::FirstAuthoritative);
    let decision = observe(&mut collector, accepted(NODE_A));
    assert_eq!(decision, CollectorDecision::Continue);
    let decision = observe(&mut collector, overloaded(NODE_A));
    assert_eq!(decision, CollectorDecision::SettleNow);
    assert_eq!(
        collector.finish(StreamTermination::Closed),
        Ok(CollectedQuery::Overloaded {
            accepted: Some(AcceptedMilestone {
                responder: responder(NODE_A),
            }),
            responder: responder(NODE_A),
        })
    );
}

#[test]
fn an_overloaded_reply_by_another_responder_than_the_accepted_one_is_a_duplicate_responder() {
    let mut collector = streaming(DuplicateResponderPolicy::RefuseConflict);
    let decision = observe(&mut collector, accepted(NODE_A));
    assert_eq!(decision, CollectorDecision::Continue);
    let decision = observe(&mut collector, overloaded(NODE_B));
    assert_eq!(
        decision,
        CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
    );
    assert_eq!(
        collector.finish(StreamTermination::Closed),
        Err(QueryFinishError::Conflict(
            QueryCollectionError::DuplicateResponder
        ))
    );
}

#[test]
fn a_terminal_reply_and_an_overloaded_reply_never_both_settle_one_command() {
    for (first, second) in [
        (committed(NODE_A), overloaded(NODE_A)),
        (denied(NODE_A), overloaded(NODE_A)),
        (overloaded(NODE_A), overloaded(NODE_A)),
        (overloaded(NODE_A), committed(NODE_A)),
        (overloaded(NODE_A), denied(NODE_A)),
    ] {
        let mut collector = streaming(DuplicateResponderPolicy::RefuseConflict);
        let decision = observe(&mut collector, first);
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut collector, second);
        assert_eq!(
            decision,
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );
    }
    for (first, second) in [
        (committed(NODE_A), overloaded(NODE_B)),
        (denied(NODE_A), overloaded(NODE_B)),
        (overloaded(NODE_A), overloaded(NODE_B)),
        (overloaded(NODE_A), committed(NODE_B)),
    ] {
        let mut collector = streaming(DuplicateResponderPolicy::RefuseConflict);
        let decision = observe(&mut collector, first);
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut collector, second);
        assert_eq!(
            decision,
            CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
        );
    }
}

#[test]
fn an_accepted_milestone_after_an_overloaded_reply_is_out_of_order() {
    for (late, error) in [
        (NODE_A, QueryCollectionError::MilestoneOutOfOrder),
        (NODE_B, QueryCollectionError::DuplicateResponder),
    ] {
        let mut collector = streaming(DuplicateResponderPolicy::RefuseConflict);
        let decision = observe(&mut collector, overloaded(NODE_A));
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut collector, accepted(late));
        assert_eq!(decision, CollectorDecision::Abort(error));
    }
}

#[test]
fn a_read_with_no_reply_yet_settles_overloaded() {
    for (consolidation, decision) in [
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
        let mut collector = Collector::read(consolidation, QueryLimits::standard());
        let observed = observe(&mut collector, overloaded(NODE_A));
        assert_eq!(observed, decision);
        assert_eq!(
            collector.finish(StreamTermination::Closed),
            Ok(CollectedQuery::Overloaded {
                accepted: None,
                responder: responder(NODE_A),
            })
        );
    }
}

#[test]
fn a_read_never_mixes_a_reply_with_an_overloaded_reply() {
    for consolidation in [
        ReadConsolidation::LatestByResponder,
        ReadConsolidation::None,
    ] {
        let mut replied = Collector::read(consolidation, QueryLimits::standard());
        let decision = observe(&mut replied, committed(NODE_A));
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut replied, overloaded(NODE_A));
        assert_eq!(
            decision,
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );

        let mut shed = Collector::read(consolidation, QueryLimits::standard());
        let decision = observe(&mut shed, overloaded(NODE_A));
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut shed, committed(NODE_A));
        assert_eq!(
            decision,
            CollectorDecision::Abort(QueryCollectionError::DuplicateTerminalReply)
        );

        let mut twice = Collector::read(consolidation, QueryLimits::standard());
        let decision = observe(&mut twice, overloaded(NODE_A));
        assert_eq!(decision, CollectorDecision::Continue);
        let decision = observe(&mut twice, overloaded(NODE_B));
        assert_eq!(
            decision,
            CollectorDecision::Abort(QueryCollectionError::DuplicateResponder)
        );
    }
}
