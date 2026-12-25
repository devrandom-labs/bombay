mod actor;
mod campaign;
mod host;
mod identity;
mod oracle;
mod runner;
mod script;
mod trace;
mod witness;

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::time::Duration;

use behavior::User;
use communication::TrySendError;

use crate::MailAddr;
use crate::ports::identity::{
    ActorHost, AuthorityTime, AuthorizationRefusal, GrantRefusal, ProofPurpose, ReplayRefusal,
    RequestBinding, VerificationFailure,
};
#[cfg(feature = "conformance")]
use crate::ports::identity::{AuthorizationDenial, InvalidEvidence};
use crate::ports::transport::{Datagram, Endpoint, Handoff};
use crate::testing::sim::{
    ClusterSimulator, DropReason, HostId, LinkError, PacketAction, PacketId, ScenarioEvent,
    ScenarioInput,
};

use self::actor::{AttemptId, Effect, Expiry, Ticket};
#[cfg(feature = "conformance")]
use self::host::PublicationRefusal;
use self::host::{
    Admission, Attempt, Config, Defect, Held, Host, INBOX_CAPACITY, Local, Observation, Outcome,
};
use self::identity::{Authority, GRANT_EXPIRY, ProofError, binding, issuer};

const CALLER: HostId = HostId::new(0);
const RECEIVER: HostId = HostId::new(1);

type Cluster = ClusterSimulator<Host>;
type Event = ScenarioEvent<Observation>;

struct Running {
    endpoint: Endpoint,
    actor: ActorHost,
}

struct Sent {
    packet: PacketId,
    datagram: Datagram,
}

fn topology(defect: Defect) -> Cluster {
    let directory = Rc::new(RefCell::new(Authority::new()));
    Cluster::new(
        vec![
            Config {
                directory: directory.clone(),
                defect: Defect::None,
                lease: None,
            },
            Config {
                directory,
                defect,
                lease: None,
            },
        ],
        NonZeroUsize::new(16).expect("finite transport capacity"),
    )
    .expect("configured cluster")
}

fn step(sim: &mut Cluster, input: ScenarioInput<Local>) -> Vec<Event> {
    sim.advance(input).expect("authored controller action")
}

fn local(sim: &mut Cluster, host: HostId, input: Local) -> Vec<Event> {
    step(sim, ScenarioInput::Local { host, input })
}

fn packet(sim: &mut Cluster, id: PacketId, action: PacketAction) -> Vec<Event> {
    step(sim, ScenarioInput::Packet { id, action })
}

fn start(sim: &mut Cluster, host: HostId) -> Endpoint {
    let events = step(sim, ScenarioInput::Start(host));
    let [
        ScenarioEvent::Started {
            host: started,
            endpoint,
        },
    ] = events.as_slice()
    else {
        panic!("expected one live session, got {events:?}");
    };
    assert_eq!(*started, host);
    endpoint.clone()
}

fn crash(sim: &mut Cluster, host: HostId, endpoint: &Endpoint) {
    let events = step(sim, ScenarioInput::Crash(host));
    assert!(matches!(
        events.as_slice(),
        [ScenarioEvent::Crashed { host: crashed, session }]
        if *crashed == host && session == endpoint.session()
    ));
}

fn rehost(sim: &mut Cluster, host: HostId, endpoint: Endpoint, now: Duration) -> Running {
    let events = local(sim, host, Local::Rehost);
    let [
        ScenarioEvent::Observed {
            session,
            observation: Observation::Hosted { actor, booted_at },
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected live hosting handoff, got {events:?}");
    };
    assert_eq!(session, endpoint.session());
    assert_eq!(actor.node, *endpoint.node());
    assert_eq!(actor.runtime, *endpoint.session());
    assert_eq!(*booted_at, now);
    Running {
        endpoint,
        actor: actor.clone(),
    }
}

fn boot(sim: &mut Cluster, host: HostId) -> Running {
    let endpoint = start(sim, host);
    rehost(sim, host, endpoint, Duration::ZERO)
}

fn submit(
    sim: &mut Cluster,
    receiver: &Running,
    id: AttemptId,
    binding: RequestBinding,
) -> Vec<Event> {
    local(
        sim,
        CALLER,
        Local::Submit(Box::new(Attempt {
            id,
            route: receiver.endpoint.clone(),
            binding,
        })),
    )
}

fn submitted(events: &[Event], attempt: AttemptId, purpose: ProofPurpose) -> Sent {
    let [
        ScenarioEvent::Enqueued {
            packet, datagram, ..
        },
        ScenarioEvent::Observed {
            observation:
                Observation::Submission {
                    attempt: observed,
                    purpose: actual,
                    handoff: Handoff::Enqueued,
                },
            ..
        },
    ] = events
    else {
        panic!("expected transport custody followed by the receipt, got {events:?}");
    };
    assert_eq!(*observed, attempt);
    assert_eq!(*actual, purpose);
    Sent {
        packet: *packet,
        datagram: datagram.clone(),
    }
}

fn deliver(sim: &mut Cluster, id: PacketId, host: HostId, from: &Endpoint) {
    let events = packet(sim, id, PacketAction::Deliver);
    assert!(
        matches!(events.as_slice(), [
            ScenarioEvent::Delivered { packet, host: target, session },
            ScenarioEvent::Observed { host: observed, session: observed_session, observation: Observation::Staged { from: peer } },
        ] if *packet == id && *target == host && *observed == host && session == observed_session && peer == from),
        "delivery and receipt staging: {events:?}",
    );
}

fn copy(sim: &mut Cluster, id: PacketId) -> PacketId {
    let events = packet(sim, id, PacketAction::Duplicate);
    let [ScenarioEvent::Duplicated { original, copy }] = events.as_slice() else {
        panic!("expected one duplicate, got {events:?}");
    };
    assert_eq!(id, *original);
    assert_ne!(id, *copy);
    *copy
}

fn verify_admission(events: &[Event], attempt: AttemptId, binding: &RequestBinding) {
    assert!(
        matches!(events, [
            ScenarioEvent::Observed { observation: Observation::Verified { attempt: verified, purpose: ProofPurpose::Request, binding: actual }, .. },
            ScenarioEvent::Observed { observation: Observation::Admission { attempt: reserved, admission: Admission::Reserved }, .. },
            ScenarioEvent::Observed { observation: Observation::Admission { attempt: mailed, admission: Admission::Mailbox(Ok(())) }, .. },
        ] if *verified == attempt && *reserved == attempt && *mailed == attempt && actual.as_ref() == binding),
        "verified binding, reserved replay entry and native admission: {events:?}",
    );
}

fn read(sim: &mut Cluster, host: HostId) -> User<MailAddr, Vec<Effect>> {
    let events = local(sim, host, Local::Read);
    let [
        ScenarioEvent::Observed {
            observation: Observation::Ledger(ledger),
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected an actor's ledger reply, got {events:?}");
    };
    ledger.clone()
}

fn observe_effect(sim: &mut Cluster, attempt: AttemptId, binding: &RequestBinding) -> Effect {
    let events = local(sim, RECEIVER, Local::ObserveEffect);
    let [
        ScenarioEvent::Observed {
            observation: Observation::Effect(effect),
            ..
        },
    ] = events.as_slice()
    else {
        panic!("expected an actor-produced effect, got {events:?}");
    };
    assert_eq!(effect.from.0, binding.target.generation);
    assert_eq!(
        effect.message,
        Effect {
            attempt,
            caller: binding.caller.clone(),
            sequence: binding.sequence
        }
    );
    effect.message.clone()
}

fn assert_uncertain(sim: &mut Cluster, attempt: AttemptId) {
    let events = local(sim, CALLER, Local::Expire(attempt));
    assert!(matches!(
        events.as_slice(),
        [ScenarioEvent::Observed {
            observation: Observation::Outcome { attempt: expired, outcome: Outcome::Uncertain }, ..
        }] if *expired == attempt
    ));
}

fn hold_capability(sim: &mut Cluster) -> Ticket {
    let events = local(sim, RECEIVER, Local::Hold);
    let held: [Event; 1] = events.try_into().expect("one held capability");
    let [
        ScenarioEvent::Observed {
            observation: Observation::Held(Held(ticket)),
            ..
        },
    ] = held
    else {
        panic!("the old actor owns a live provider");
    };
    ticket
}

#[test]
fn crash_after_staging_leaves_the_caller_uncertain_and_the_new_actor_empty() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    assert_ne!(caller.endpoint.session(), receiver.endpoint.session());
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 0);
    let events = submit(&mut sim, &receiver, attempt, request);
    let request = submitted(&events, attempt, ProofPurpose::Request);
    deliver(&mut sim, request.packet, RECEIVER, &caller.endpoint);

    crash(&mut sim, RECEIVER, &receiver.endpoint);
    assert_uncertain(&mut sim, attempt);
    let replacement = start(&mut sim, RECEIVER);
    let absent = local(&mut sim, RECEIVER, Local::Admit(attempt));
    assert!(matches!(absent.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::Admission {
            attempt: missing, admission: Admission::NotStaged,
        }, .. },
    ] if *missing == attempt));
    let ledger = read(&mut sim, RECEIVER);
    assert_eq!(ledger.message.as_slice(), &[]);
    assert_eq!(ledger.from.0, receiver.actor.generation);
    assert_ne!(replacement.session(), receiver.endpoint.session());
    assert!(sim.pending().next().is_none());
}

struct Restart {
    first_ledger: Vec<Effect>,
    new_ledger: Vec<Effect>,
    replay: Vec<Event>,
    expected: RequestBinding,
}

fn restart_after_effect(defect: Defect) -> Restart {
    let mut sim = topology(defect);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 7);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let submitted = submitted(&events, attempt, ProofPurpose::Request);
    let duplicate = copy(&mut sim, submitted.packet);
    let held_packet = copy(&mut sim, submitted.packet);

    deliver(&mut sim, submitted.packet, RECEIVER, &caller.endpoint);
    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    verify_admission(&events, attempt, &request);
    let effect = observe_effect(&mut sim, attempt, &request);
    let caller_ledger = read(&mut sim, CALLER);
    let receiver_ledger = read(&mut sim, RECEIVER);
    assert_eq!(caller_ledger.from, receiver_ledger.from);
    assert!(
        caller_ledger.message.is_empty(),
        "equal numeric actor addresses must stay isolated"
    );
    assert_eq!(receiver_ledger.message, [effect]);

    deliver(&mut sim, duplicate, RECEIVER, &caller.endpoint);
    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    assert_replayed(&events, attempt, &request);
    let ticket = hold_capability(&mut sim);

    assert_eq!(
        sim.pending().collect::<Vec<_>>(),
        [held_packet],
        "the effect's reply has not been submitted"
    );
    crash(&mut sim, RECEIVER, &receiver.endpoint);
    let old_provider = ticket.complete(());
    assert!(matches!(
        old_provider,
        Err(crate::actors::external::Outcome::Completed(()))
    ));
    assert_uncertain(&mut sim, attempt);

    let endpoint = start(&mut sim, RECEIVER);
    assert_ne!(endpoint.session(), receiver.endpoint.session());
    let new_ledger = read(&mut sim, RECEIVER).message;
    let replacement = rehost(&mut sim, RECEIVER, endpoint, Duration::ZERO);

    refuse_old_destination(
        &mut sim,
        &caller.endpoint,
        Sent {
            packet: held_packet,
            datagram: submitted.datagram,
        },
        Attempt {
            id: attempt,
            route: replacement.endpoint.clone(),
            binding: request.clone(),
        },
    );

    let rebound = AttemptId(2);
    let expected = binding(
        &caller.endpoint,
        replacement.actor.clone(),
        request.sequence,
    );
    assert_eq!(expected.caller, request.caller);
    let events = submit(&mut sim, &replacement, rebound, expected.clone());
    let fresh = self::submitted(&events, rebound, ProofPurpose::Request);
    deliver(&mut sim, fresh.packet, RECEIVER, &caller.endpoint);
    let replay = local(&mut sim, RECEIVER, Local::Admit(rebound));
    if matches!(
        replay.as_slice(),
        [
            _,
            _,
            ScenarioEvent::Observed {
                observation: Observation::Admission {
                    admission: Admission::Mailbox(Ok(())),
                    ..
                },
                ..
            }
        ]
    ) {
        let effect = observe_effect(&mut sim, rebound, &expected);
        let ledger = read(&mut sim, RECEIVER);
        assert_eq!(ledger.message.last(), Some(&effect));
    }
    Restart {
        first_ledger: receiver_ledger.message,
        new_ledger,
        replay,
        expected,
    }
}

fn refuse_old_destination(sim: &mut Cluster, from: &Endpoint, old: Sent, reroute: Attempt) {
    let events = packet(sim, old.packet, PacketAction::Deliver);
    assert!(matches!(events.as_slice(),
        [ScenarioEvent::Dropped { packet, reason: DropReason::StaleDestination }] if *packet == old.packet
    ));

    let Attempt { id, route, binding } = reroute;
    let events = local(
        sim,
        CALLER,
        Local::Forward {
            attempt: id,
            to: route,
            datagram: old.datagram,
        },
    );
    let old_frame = submitted(&events, id, ProofPurpose::Request);
    deliver(sim, old_frame.packet, RECEIVER, from);
    let events = local(sim, RECEIVER, Local::Admit(id));
    assert!(matches!(
        events.as_slice(),
        [
            ScenarioEvent::Observed { observation: Observation::Verified { binding: actual, .. }, .. },
            ScenarioEvent::Observed { observation: Observation::Admission { admission: Admission::Target, .. }, .. },
        ] if actual.as_ref() == &binding
    ));
}

fn assert_replayed(events: &[Event], attempt: AttemptId, binding: &RequestBinding) {
    assert!(
        matches!(events, [
            ScenarioEvent::Observed { observation: Observation::Verified { attempt: verified, binding: actual, .. }, .. },
            ScenarioEvent::Observed { observation: Observation::Admission { attempt: refused, admission: Admission::Refused(AuthorizationRefusal::Replay(ReplayRefusal::Replayed)) }, .. },
        ] if *verified == attempt && *refused == attempt && actual.as_ref() == binding),
        "exact binding verified before replay refusal: {events:?}",
    );
}

#[test]
fn crash_after_effect_discards_the_actor_and_replay_window() {
    let restart = restart_after_effect(Defect::None);
    assert!(
        restart.new_ledger.is_empty(),
        "a replacement starts with an empty native actor"
    );
    verify_admission(&restart.replay, AttemptId(2), &restart.expected);
}

#[test]
fn retaining_the_old_actor_ledger_falsifies_the_empty_boot_witness() {
    let defect = Defect::Ledger(Rc::new(RefCell::new(Vec::new())));
    let restart = restart_after_effect(defect);
    assert_eq!(restart.new_ledger, restart.first_ledger);
    assert_eq!(restart.new_ledger.len(), 1);
    verify_admission(&restart.replay, AttemptId(2), &restart.expected);
}

#[test]
fn retaining_the_replay_window_refuses_a_freshly_verified_rebound_request() {
    let restart = restart_after_effect(Defect::retain_replay());
    assert_eq!(restart.new_ledger.as_slice(), &[]);
    assert_replayed(&restart.replay, AttemptId(2), &restart.expected);
}

#[test]
fn lost_enqueue_receipt_can_be_followed_by_a_correlated_actor_reply() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 5);
    let armed = step(
        &mut sim,
        ScenarioInput::LoseNextReceipt {
            from: CALLER,
            to: RECEIVER,
        },
    );
    assert!(matches!(
        armed.as_slice(),
        [ScenarioEvent::ReceiptLossArmed {
            from: CALLER,
            to: RECEIVER
        }]
    ));

    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let [
        ScenarioEvent::Enqueued { packet, .. },
        ScenarioEvent::Observed {
            observation:
                Observation::Submission {
                    attempt: observed,
                    handoff:
                        Handoff::Uncertain {
                            cause: LinkError::ReceiptLost,
                        },
                    purpose: ProofPurpose::Request,
                },
            ..
        },
    ] = events.as_slice()
    else {
        panic!("custody stays visible only in the controller trace: {events:?}");
    };
    assert_eq!(*observed, attempt);
    deliver(&mut sim, *packet, RECEIVER, &caller.endpoint);
    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    verify_admission(&events, attempt, &request);
    observe_effect(&mut sim, attempt, &request);
    let events = local(&mut sim, RECEIVER, Local::Publish(attempt));
    let reply = submitted(&events, attempt, ProofPurpose::Reply);
    deliver(&mut sim, reply.packet, CALLER, &receiver.endpoint);
    let events = local(&mut sim, CALLER, Local::AcceptReply(attempt));
    assert!(matches!(
        events.as_slice(),
        [
            ScenarioEvent::Observed { observation: Observation::Verified { attempt: checked, purpose: ProofPurpose::Reply, binding: actual }, .. },
            ScenarioEvent::Observed { observation: Observation::Outcome { attempt: completed, outcome: Outcome::Completed }, .. },
        ] if *checked == attempt && *completed == attempt && actual.as_ref() == &request
    ));
}

#[test]
fn forwarded_originals_use_the_proved_caller_for_replay_and_reply_routing() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 7);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let original = submitted(&events, attempt, ProofPurpose::Request);
    let forward = |sim: &mut Cluster| {
        let events = local(
            sim,
            RECEIVER,
            Local::Forward {
                attempt,
                to: receiver.endpoint.clone(),
                datagram: original.datagram.clone(),
            },
        );
        let forwarded = submitted(&events, attempt, ProofPurpose::Request);
        deliver(sim, forwarded.packet, RECEIVER, &receiver.endpoint);
        local(sim, RECEIVER, Local::Admit(attempt))
    };
    let accepted = forward(&mut sim);
    verify_admission(&accepted, attempt, &request);
    let replayed = forward(&mut sim);
    assert_replayed(&replayed, attempt, &request);
    observe_effect(&mut sim, attempt, &request);
    let events = local(&mut sim, RECEIVER, Local::Publish(attempt));
    assert!(
        matches!(events.as_slice(), [ScenarioEvent::Enqueued { to, .. }, _] if to == &caller.endpoint)
    );
    let reply = submitted(&events, attempt, ProofPurpose::Reply);
    deliver(&mut sim, reply.packet, CALLER, &receiver.endpoint);
    let events = local(&mut sim, CALLER, Local::AcceptReply(attempt));
    assert!(matches!(events.as_slice(), [_, ScenarioEvent::Observed {
        observation: Observation::Outcome { attempt: completed, outcome: Outcome::Completed }, ..
    }] if *completed == attempt));
}

#[test]
fn revoked_grant_and_rotated_key_each_refuse_at_the_owning_stage() {
    enum Fault {
        Grant,
        Key,
    }
    for fault in [Fault::Grant, Fault::Key] {
        let mut sim = topology(Defect::None);
        let caller = boot(&mut sim, CALLER);
        let receiver = boot(&mut sim, RECEIVER);
        let attempt = AttemptId(1);
        let request = binding(&caller.endpoint, receiver.actor.clone(), 2);
        let events = submit(&mut sim, &receiver, attempt, request.clone());
        let sent = submitted(&events, attempt, ProofPurpose::Request);
        deliver(&mut sim, sent.packet, RECEIVER, &caller.endpoint);
        let change = match fault {
            Fault::Grant => Local::Revoke(issuer()),
            Fault::Key => Local::Rotate(request.caller.principal.clone()),
        };
        let change = local(&mut sim, RECEIVER, change);
        let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
        match fault {
            Fault::Grant => {
                assert!(
                    matches!(change.as_slice(), [
                    ScenarioEvent::Observed { observation: Observation::Revoked(principal), .. },
                ] if principal == &issuer()),
                    "authored grant revocation: {change:?}"
                );
                assert_revoked(&events, &request);
            }
            Fault::Key => {
                assert!(
                    matches!(change.as_slice(), [
                    ScenarioEvent::Observed { observation: Observation::Rotated(principal), .. },
                ] if principal == &request.caller.principal),
                    "authored key rotation: {change:?}"
                );
                assert!(matches!(events.as_slice(), [
                    ScenarioEvent::Observed { observation: Observation::VerificationRefused {
                        attempt: refused, cause: VerificationFailure::Stale(Some(ProofError::KeyRevision)),
                    }, .. },
                ] if *refused == attempt));
            }
        }
        let ledger = read(&mut sim, RECEIVER);
        assert_eq!(ledger.message.as_slice(), &[]);
        assert_uncertain(&mut sim, attempt);
    }
}

fn assert_revoked(events: &[Event], request: &RequestBinding) {
    assert!(
        matches!(events, [
        ScenarioEvent::Observed { observation: Observation::Verified { binding: actual, .. }, .. },
        ScenarioEvent::Observed { observation: Observation::Admission {
            admission: Admission::Refused(AuthorizationRefusal::Delegation(GrantRefusal::Revoked)), ..
        }, .. },
    ] if actual.as_ref() == request),
        "the exact verified request must be refused by the revoked grant: {events:?}"
    );
}

#[test]
fn an_unrelated_key_rotation_keeps_a_proof_valid_at_the_new_epoch() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 2);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let sent = submitted(&events, attempt, ProofPurpose::Request);
    deliver(&mut sim, sent.packet, RECEIVER, &caller.endpoint);

    let unrelated = identity::caller(&receiver.endpoint).principal;
    assert_ne!(unrelated, request.caller.principal);
    let rotation = local(&mut sim, RECEIVER, Local::Rotate(unrelated.clone()));
    assert!(matches!(rotation.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::Rotated(principal), .. },
    ] if *principal == unrelated));
    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    verify_admission(&events, attempt, &request);
}

#[test]
fn delegation_expires_at_its_exact_deadline_independently_of_timer_ticks() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let deadline = Duration::from_secs(10);
    local(
        &mut sim,
        RECEIVER,
        Local::Schedule {
            id: 7,
            at: deadline,
        },
    );
    local(
        &mut sim,
        CALLER,
        Local::Schedule {
            id: 2,
            at: deadline,
        },
    );

    let first = AttemptId(1);
    let second = AttemptId(2);
    let before = binding(&caller.endpoint, receiver.actor.clone(), 1);
    let at = binding(&caller.endpoint, receiver.actor.clone(), 2);
    let events = submit(&mut sim, &receiver, first, before.clone());
    let first_packet = submitted(&events, first, ProofPurpose::Request);
    let events = submit(&mut sim, &receiver, second, at.clone());
    let second_packet = submitted(&events, second, ProofPurpose::Request);
    deliver(&mut sim, first_packet.packet, RECEIVER, &caller.endpoint);
    deliver(&mut sim, second_packet.packet, RECEIVER, &caller.endpoint);

    let just_before = deadline
        .checked_sub(Duration::from_nanos(1))
        .expect("deadline is after zero");
    let tick = step(&mut sim, ScenarioInput::AdvanceMonotonic(just_before));
    assert!(matches!(tick.as_slice(), [ScenarioEvent::TickAdvanced(_)]));
    let time = step(
        &mut sim,
        ScenarioInput::AdvanceAuthority(AuthorityTime(GRANT_EXPIRY.0 - 1)),
    );
    assert!(matches!(
        time.as_slice(),
        [ScenarioEvent::AuthorityAdvanced(_)]
    ));
    let events = local(&mut sim, RECEIVER, Local::Admit(first));
    verify_admission(&events, first, &before);
    let first_effect = observe_effect(&mut sim, first, &before);

    let time = step(&mut sim, ScenarioInput::AdvanceAuthority(GRANT_EXPIRY));
    assert!(matches!(
        time.as_slice(),
        [ScenarioEvent::AuthorityAdvanced(GRANT_EXPIRY)]
    ));
    let events = local(&mut sim, RECEIVER, Local::Admit(second));
    assert!(matches!(events.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::Verified { binding: actual, .. }, .. },
        ScenarioEvent::Observed { observation: Observation::Admission { attempt: refused,
            admission: Admission::Refused(AuthorizationRefusal::Delegation(GrantRefusal::Expired)), .. }, .. },
    ] if actual.as_ref() == &at && *refused == second));
    let tick = step(&mut sim, ScenarioInput::AdvanceMonotonic(deadline));
    assert_native_expirations(&tick, deadline, &caller, &receiver);
    let ledger = read(&mut sim, RECEIVER);
    assert_eq!(ledger.message, [first_effect]);
}

fn assert_native_expirations(
    tick: &[Event],
    deadline: Duration,
    caller: &Running,
    receiver: &Running,
) {
    let [
        ScenarioEvent::TickAdvanced(now),
        ScenarioEvent::Observed {
            host: CALLER,
            session: caller_session,
            observation: Observation::TimerExpired(first),
        },
        ScenarioEvent::Observed {
            host: RECEIVER,
            session: receiver_session,
            observation: Observation::TimerExpired(second),
        },
    ] = tick
    else {
        panic!("both native actors must observe the due timer inputs: {tick:?}");
    };
    assert_eq!(*now, deadline);
    assert_eq!(caller_session, caller.endpoint.session());
    assert_eq!(receiver_session, receiver.endpoint.session());
    assert_eq!(
        *first,
        User::new(
            MailAddr(caller.actor.generation),
            Expiry {
                at: deadline,
                key: 2,
                value: 2,
            }
        )
    );
    assert_eq!(
        *second,
        User::new(
            MailAddr(receiver.actor.generation),
            Expiry {
                at: deadline,
                key: 7,
                value: 7,
            }
        )
    );
}

#[test]
fn inbox_overflow_preserves_staged_copies_and_the_earlier_transport_receipt() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 1);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let sent = submitted(&events, attempt, ProofPurpose::Request);
    for _ in 0..INBOX_CAPACITY {
        let copy = copy(&mut sim, sent.packet);
        deliver(&mut sim, copy, RECEIVER, &caller.endpoint);
    }
    let events = packet(&mut sim, sent.packet, PacketAction::Deliver);
    let [
        ScenarioEvent::Delivered {
            packet,
            host: RECEIVER,
            ..
        },
        ScenarioEvent::Observed {
            host: RECEIVER,
            observation: Observation::InboxFull { from, datagram },
            ..
        },
    ] = events.as_slice()
    else {
        panic!("full fixture inbox must return the original after delivery: {events:?}");
    };
    assert_eq!(*packet, sent.packet);
    assert_eq!(from, &caller.endpoint);
    assert_eq!(datagram, &sent.datagram);
    assert_eq!(
        datagram.protected().as_ptr(),
        sent.datagram.protected().as_ptr()
    );
    assert_eq!(datagram.proof().as_ptr(), sent.datagram.proof().as_ptr());
    assert!(sim.pending().next().is_none());

    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    verify_admission(&events, attempt, &request);
    for _ in 1..INBOX_CAPACITY {
        let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
        assert_replayed(&events, attempt, &request);
    }
    let effect = observe_effect(&mut sim, attempt, &request);
    let ledger = read(&mut sim, RECEIVER);
    assert_eq!(ledger.message, [effect]);
}

#[cfg(feature = "conformance")]
#[test]
fn equal_forbidden_bytes_cannot_settle_the_wrong_outstanding_request() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let first = AttemptId(1);
    let second = AttemptId(2);
    let first_binding = binding(&caller.endpoint, receiver.actor.clone(), 1);
    let second_binding = binding(&caller.endpoint, receiver.actor.clone(), 2);
    for (attempt, request) in [(first, &first_binding), (second, &second_binding)] {
        let events = submit(&mut sim, &receiver, attempt, request.clone());
        let sent = submitted(&events, attempt, ProofPurpose::Request);
        deliver(&mut sim, sent.packet, RECEIVER, &caller.endpoint);
    }
    local(&mut sim, RECEIVER, Local::Revoke(issuer()));
    let [first_denial, second_denial] =
        [(first, &first_binding), (second, &second_binding)].map(|(attempt, binding)| {
            let admissions = local(&mut sim, RECEIVER, Local::Admit(attempt));
            assert_revoked(&admissions, binding);
            let events = local(&mut sim, RECEIVER, Local::Publish(attempt));
            submitted(&events, attempt, ProofPurpose::Denial)
        });
    assert_eq!(
        first_denial.datagram.protected(),
        AuthorizationDenial::Forbidden.protected_bytes()
    );
    assert_eq!(
        first_denial.datagram.protected(),
        second_denial.datagram.protected()
    );
    assert_ne!(
        first_denial.datagram.proof(),
        second_denial.datagram.proof()
    );

    let first_copy = copy(&mut sim, first_denial.packet);
    let second_copy = copy(&mut sim, second_denial.packet);
    for (attempt, packet) in [(first, second_copy), (second, first_copy)] {
        deliver(&mut sim, packet, CALLER, &receiver.endpoint);
        let events = local(&mut sim, CALLER, Local::AcceptReply(attempt));
        assert!(matches!(events.as_slice(), [
            ScenarioEvent::Observed { observation: Observation::VerificationRefused {
                attempt: refused, cause: VerificationFailure::Invalid(InvalidEvidence::Binding),
            }, .. },
        ] if *refused == attempt));
    }

    for (attempt, sent, binding) in [
        (first, first_denial, first_binding),
        (second, second_denial, second_binding),
    ] {
        deliver(&mut sim, sent.packet, CALLER, &receiver.endpoint);
        let events = local(&mut sim, CALLER, Local::AcceptReply(attempt));
        assert!(matches!(events.as_slice(), [
            ScenarioEvent::Observed { observation: Observation::Verified {
                attempt: verified, purpose: ProofPurpose::Denial, binding: actual,
            }, .. },
            ScenarioEvent::Observed { observation: Observation::Outcome {
                attempt: refused, outcome: Outcome::Denied(AuthorizationDenial::Forbidden),
            }, .. },
        ] if *verified == attempt && *refused == attempt && actual.as_ref() == &binding));
    }
    let ledger = read(&mut sim, RECEIVER);
    assert_eq!(ledger.message.as_slice(), &[]);
}

#[test]
fn native_mailbox_pressure_does_not_erase_verification_or_replay_reservation() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let mut effects = Vec::new();
    for id in 1..=3 {
        let attempt = AttemptId(id);
        let request = binding(&caller.endpoint, receiver.actor.clone(), u64::from(id));
        let events = submit(&mut sim, &receiver, attempt, request.clone());
        let sent = submitted(&events, attempt, ProofPurpose::Request);
        deliver(&mut sim, sent.packet, RECEIVER, &caller.endpoint);
        let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
        if id < 3 {
            verify_admission(&events, attempt, &request);
            effects.push((attempt, request));
        } else {
            assert!(matches!(events.as_slice(), [
                ScenarioEvent::Observed { observation: Observation::Verified { binding: actual, .. }, .. },
                ScenarioEvent::Observed { observation: Observation::Admission { admission: Admission::Reserved, .. }, .. },
                ScenarioEvent::Observed { observation: Observation::Admission {
                    attempt: refused, admission: Admission::Mailbox(Err(TrySendError::Full(effect))),
                }, .. },
            ] if actual.as_ref() == &request && *refused == attempt && effect.attempt == attempt
                && effect.caller == request.caller && effect.sequence == request.sequence));
        }
    }

    let expected = effects
        .iter()
        .map(|(attempt, request)| observe_effect(&mut sim, *attempt, request))
        .collect::<Vec<_>>();
    let ledger = read(&mut sim, RECEIVER);
    assert_eq!(ledger.message, expected);
}

#[test]
fn the_fixture_cannot_protect_a_request_for_a_foreign_caller_runtime() {
    let mut sim = topology(Defect::None);
    boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let foreign = binding(&receiver.endpoint, receiver.actor.clone(), 2);
    let events = submit(&mut sim, &receiver, attempt, foreign);
    assert!(matches!(events.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::ProtectionRefused {
            attempt: refused, purpose: ProofPurpose::Request, cause: ProofError::WrongEndpoint,
        }, .. },
    ] if *refused == attempt));
    assert!(sim.pending().next().is_none());
}

#[cfg(feature = "conformance")]
#[test]
fn an_unpublished_denial_leaves_the_caller_uncertain() {
    let mut sim = topology(Defect::None);
    let caller = boot(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller.endpoint, receiver.actor.clone(), 1);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let sent = submitted(&events, attempt, ProofPurpose::Request);
    deliver(&mut sim, sent.packet, RECEIVER, &caller.endpoint);
    local(
        &mut sim,
        RECEIVER,
        Local::Revoke(request.scope.actor.controller),
    );
    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    assert!(matches!(
        events.as_slice(),
        [
            ScenarioEvent::Observed {
                observation: Observation::Verified { .. },
                ..
            },
            ScenarioEvent::Observed {
                observation: Observation::Admission {
                    admission: Admission::Refused(AuthorizationRefusal::Hosting),
                    ..
                },
                ..
            },
        ]
    ));
    let events = local(&mut sim, RECEIVER, Local::Publish(attempt));
    assert!(matches!(events.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::PublicationRefused {
            attempt: refused, cause: PublicationRefusal::Authority(AuthorizationRefusal::Hosting),
        }, .. },
    ] if *refused == attempt));
    assert_uncertain(&mut sim, attempt);
    assert!(sim.pending().next().is_none());
}

#[cfg(feature = "conformance")]
#[test]
fn a_verified_caller_without_a_registered_route_remains_uncertain() {
    let mut sim = topology(Defect::None);
    let caller = start(&mut sim, CALLER);
    let receiver = boot(&mut sim, RECEIVER);
    let attempt = AttemptId(1);
    let request = binding(&caller, receiver.actor.clone(), 1);
    let events = submit(&mut sim, &receiver, attempt, request.clone());
    let sent = submitted(&events, attempt, ProofPurpose::Request);
    deliver(&mut sim, sent.packet, RECEIVER, &caller);

    let events = local(&mut sim, RECEIVER, Local::Admit(attempt));
    assert!(matches!(events.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::Verified { binding: actual, .. }, .. },
        ScenarioEvent::Observed { observation: Observation::Admission {
            attempt: refused, admission: Admission::Refused(AuthorizationRefusal::Session),
        }, .. },
    ] if actual.as_ref() == &request && *refused == attempt));
    let events = local(&mut sim, RECEIVER, Local::Publish(attempt));
    assert!(matches!(events.as_slice(), [
        ScenarioEvent::Observed { observation: Observation::PublicationRefused {
            attempt: refused, cause: PublicationRefusal::MissingRoute(caller),
        }, .. },
    ] if *refused == attempt && caller == &request.caller));
    assert_uncertain(&mut sim, attempt);
    assert!(sim.pending().next().is_none());
}
