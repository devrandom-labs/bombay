//! Public SIM transport contracts without an application or an adapter SDK.

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bombay::ports::identity::{AuthorityTime, NodeAid};
use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use bombay::testing::sim::{
    ClusterSimulator, DropReason, HostId, HostInput, HostStep, LinkError, LinkState, PacketAction,
    PacketId, ScenarioError, ScenarioEvent, ScenarioInput, SimHost,
};
use cesr::core::matter::builder::MatterBuilder;
use cesr::core::matter::code::{CesrCode, DigestCode, VerKeyCode};
use cesr::core::matter::matter::Matter;
use keri_events::{BasicPrefix, Identifier, Said};
use proptest::prelude::*;

const LEFT: HostId = HostId::new(0);
const RIGHT: HostId = HostId::new(1);

struct Submission {
    to: Endpoint,
    datagram: Datagram,
}

#[derive(Debug)]
enum Observation {
    Handoff(Handoff<LinkError>),
    Received {
        from: Endpoint,
        datagram: Datagram,
    },
    Tick {
        now: Duration,
        authority: AuthorityTime,
    },
}

#[derive(Default)]
struct Starts {
    refuse: usize,
    boots: Vec<Boot>,
}

struct Boot {
    endpoint: Endpoint,
    now: Duration,
}

struct Probe;

#[derive(Debug, thiserror::Error)]
#[error("fixture refused startup")]
struct Refused;

impl SimHost for Probe {
    type Config = Rc<RefCell<Starts>>;
    type Input = Submission;
    type Observation = Observation;
    type StartupError = Refused;

    fn boot(config: &Self::Config, endpoint: &Endpoint, now: Duration) -> Result<Self, Refused> {
        let mut starts = config.borrow_mut();
        starts.boots.push(Boot {
            endpoint: endpoint.clone(),
            now,
        });
        if starts.refuse == 0 {
            Ok(Self)
        } else {
            starts.refuse -= 1;
            Err(Refused)
        }
    }

    fn advance(&mut self, input: HostInput<Submission>, step: &mut HostStep<'_, Observation>) {
        let observation = match input {
            HostInput::Local(Submission { to, datagram }) => {
                Observation::Handoff(step.try_send(&to, datagram))
            }
            HostInput::Packet { from, datagram } => Observation::Received { from, datagram },
            HostInput::Tick(now) => Observation::Tick {
                now,
                authority: step.authority(),
            },
        };
        step.observe(observation);
    }
}

type Sim = ClusterSimulator<Probe>;
type Event = ScenarioEvent<Observation>;

struct Pair {
    sim: Sim,
    left: Endpoint,
    right: Endpoint,
}

impl Pair {
    fn new(limit: NonZeroUsize) -> Self {
        let mut sim =
            Sim::new(vec![Rc::default(), Rc::default()], limit).expect("two configured hosts");
        let left = start(&mut sim, LEFT);
        let right = start(&mut sim, RIGHT);
        Self { sim, left, right }
    }

    fn submit(&mut self, datagram: Datagram) -> Vec<Event> {
        submit(&mut self.sim, LEFT, &self.right, datagram)
    }
}

fn apply(sim: &mut Sim, action: ScenarioInput<Submission>) -> Vec<Event> {
    sim.advance(action)
        .expect("authored valid controller action")
}

fn start(sim: &mut Sim, id: HostId) -> Endpoint {
    let events = apply(sim, ScenarioInput::Start(id));
    let [ScenarioEvent::Started { host, endpoint }] = events.as_slice() else {
        panic!("expected startup: {events:?}");
    };
    assert_eq!(*host, id);
    endpoint.clone()
}

fn submit(sim: &mut Sim, from: HostId, to: &Endpoint, datagram: Datagram) -> Vec<Event> {
    apply(
        sim,
        ScenarioInput::Local {
            host: from,
            input: Submission {
                to: to.clone(),
                datagram,
            },
        },
    )
}

fn enqueued(events: &[Event], datagram: &Datagram) -> PacketId {
    let [
        ScenarioEvent::Enqueued {
            packet,
            datagram: queued,
            ..
        },
        ScenarioEvent::Observed {
            observation: Observation::Handoff(Handoff::Enqueued),
            ..
        },
    ] = events
    else {
        panic!("expected definitive local custody: {events:?}");
    };
    assert_same_bytes(queued, datagram);
    *packet
}

fn payload(value: u8) -> Datagram {
    Datagram::new(Arc::from([value, 0, 1]), Arc::from([2, value, 3]))
}

fn assert_same_bytes(actual: &Datagram, original: &Datagram) {
    assert_eq!(actual, original);
    assert_eq!(actual.protected().as_ptr(), original.protected().as_ptr());
    assert_eq!(actual.proof().as_ptr(), original.proof().as_ptr());
}

fn action(id: PacketId, action: PacketAction) -> ScenarioInput<Submission> {
    ScenarioInput::Packet { id, action }
}

fn receive(pair: &mut Pair, id: PacketId, expected: &Datagram) {
    let events = apply(&mut pair.sim, action(id, PacketAction::Deliver));
    let [
        ScenarioEvent::Delivered {
            packet,
            host: RIGHT,
            session,
        },
        ScenarioEvent::Observed {
            host: RIGHT,
            session: live,
            observation: Observation::Received { from, datagram },
        },
    ] = events.as_slice()
    else {
        panic!("expected selected native host input: {events:?}");
    };
    assert_eq!(*packet, id);
    assert_eq!(session, pair.right.session());
    assert_eq!(session, live);
    assert_eq!(from, &pair.left);
    assert_same_bytes(datagram, expected);
}

fn dropped(sim: &mut Sim, id: PacketId, operation: PacketAction, expected: DropReason) {
    let events = apply(sim, action(id, operation));
    assert!(
        matches!(events.as_slice(), [
        ScenarioEvent::Dropped { packet, reason },
    ] if *packet == id && *reason == expected),
        "expected one final drop: {events:?}"
    );
}

fn duplicate(sim: &mut Sim, id: PacketId) -> PacketId {
    let events = apply(sim, action(id, PacketAction::Duplicate));
    let [ScenarioEvent::Duplicated { original, copy }] = events.as_slice() else {
        panic!("expected one copy: {events:?}");
    };
    assert_eq!(*original, id);
    assert_ne!(*copy, id);
    *copy
}

#[test]
fn copied_packets_inherit_delay_and_keep_original_buffers() {
    let mut pair = Pair::new(NonZeroUsize::new(3).expect("space for three copies"));
    let first = payload(1);
    let second = payload(2);
    let events = pair.submit(first.clone());
    let first_id = enqueued(&events, &first);
    let events = pair.submit(second.clone());
    let second_id = enqueued(&events, &second);
    let until = Duration::from_secs(3);
    let delay = apply(
        &mut pair.sim,
        action(first_id, PacketAction::Delay { until }),
    );
    assert!(matches!(delay.as_slice(), [
        ScenarioEvent::Delayed { packet, until: at },
    ] if *packet == first_id && *at == until));
    let too_early = pair.sim.advance(action(
        first_id,
        PacketAction::Delay {
            until: Duration::ZERO,
        },
    ));
    assert!(matches!(too_early, Err(ScenarioError::DelayRegression(id)) if id == first_id));
    let copy = duplicate(&mut pair.sim, first_id);
    assert_eq!(
        pair.sim.pending().collect::<Vec<_>>(),
        [first_id, second_id, copy]
    );

    for id in [first_id, copy] {
        let early = pair.sim.advance(action(id, PacketAction::Deliver));
        assert!(matches!(early, Err(ScenarioError::NotDue(packet)) if packet == id));
    }
    receive(&mut pair, second_id, &second);
    apply(&mut pair.sim, ScenarioInput::AdvanceMonotonic(until));
    receive(&mut pair, copy, &first);
    receive(&mut pair, first_id, &first);
    assert!(pair.sim.pending().next().is_none());
}

#[test]
fn a_refused_copy_keeps_the_original_and_does_not_consume_an_ordinal() {
    let mut pair = Pair::new(NonZeroUsize::MIN);
    let datagram = payload(1);
    let events = pair.submit(datagram.clone());
    let original = enqueued(&events, &datagram);
    let overflow = pair.sim.advance(action(original, PacketAction::Duplicate));
    assert!(matches!(overflow, Err(ScenarioError::PacketCapacity)));
    assert_eq!(pair.sim.pending().collect::<Vec<_>>(), [original]);
    receive(&mut pair, original, &datagram);

    let already_delivered = pair.sim.advance(action(original, PacketAction::Deliver));
    assert!(matches!(already_delivered, Err(ScenarioError::UnknownPacket(id)) if id == original));
    let events = pair.submit(datagram.clone());
    let next = enqueued(&events, &datagram);
    assert_eq!(next.get(), original.get() + 1);
}

#[test]
fn receipt_loss_survives_refusal_and_applies_only_to_the_requested_direction() {
    let mut pair = Pair::new(NonZeroUsize::MIN);
    let events = apply(
        &mut pair.sim,
        ScenarioInput::LoseNextReceipt {
            from: LEFT,
            to: RIGHT,
        },
    );
    assert!(matches!(
        events.as_slice(),
        [ScenarioEvent::ReceiptLossArmed {
            from: LEFT,
            to: RIGHT
        }]
    ));
    let original = payload(42);
    let reverse = submit(&mut pair.sim, RIGHT, &pair.left, original.clone());
    let blocker = enqueued(&reverse, &original);
    let refused = pair.submit(original.clone());
    let [
        ScenarioEvent::Observed {
            observation:
                Observation::Handoff(Handoff::Refused {
                    datagram,
                    cause: LinkError::PacketCapacity,
                }),
            ..
        },
    ] = refused.as_slice()
    else {
        panic!("expected exact refusal with no custody event: {refused:?}");
    };
    assert_same_bytes(datagram, &original);
    dropped(
        &mut pair.sim,
        blocker,
        PacketAction::Drop,
        DropReason::Scheduled,
    );

    let events = pair.submit(original.clone());
    let [
        ScenarioEvent::Enqueued {
            packet,
            from,
            to,
            datagram,
        },
        ScenarioEvent::Observed {
            observation:
                Observation::Handoff(Handoff::Uncertain {
                    cause: LinkError::ReceiptLost,
                }),
            ..
        },
    ] = events.as_slice()
    else {
        panic!("the hidden receipt follows actual custody: {events:?}")
    };
    assert_eq!(from, &pair.left);
    assert_eq!(to, &pair.right);
    assert_same_bytes(datagram, &original);
    let hidden = *packet;
    let changed = apply(
        &mut pair.sim,
        ScenarioInput::SetLink {
            from: LEFT,
            to: RIGHT,
            state: LinkState::Partitioned,
        },
    );
    assert!(matches!(
        changed.as_slice(),
        [ScenarioEvent::LinkChanged {
            from: LEFT,
            to: RIGHT,
            state: LinkState::Partitioned
        }]
    ));
    dropped(
        &mut pair.sim,
        hidden,
        PacketAction::Deliver,
        DropReason::Partitioned,
    );

    let events = pair.submit(original.clone());
    let pending = enqueued(&events, &original);
    apply(
        &mut pair.sim,
        ScenarioInput::SetLink {
            from: LEFT,
            to: RIGHT,
            state: LinkState::Connected,
        },
    );
    receive(&mut pair, pending, &original);
}

#[test]
fn pending_packets_distinguish_offline_from_replacement_sessions() {
    let mut pair = Pair::new(NonZeroUsize::new(2).expect("space for an original and copy"));
    let original = payload(3);
    let events = pair.submit(original.clone());
    let first = enqueued(&events, &original);
    let second = duplicate(&mut pair.sim, first);
    let crashed = apply(&mut pair.sim, ScenarioInput::Crash(RIGHT));
    assert!(
        matches!(crashed.as_slice(), [ScenarioEvent::Crashed { host: RIGHT, session }] if session == pair.right.session())
    );
    dropped(
        &mut pair.sim,
        first,
        PacketAction::Deliver,
        DropReason::DestinationDown,
    );
    let new = start(&mut pair.sim, RIGHT);
    assert_eq!(new.node(), pair.right.node());
    assert_ne!(new.session(), pair.right.session());
    assert_ne!(new.session(), pair.left.session());
    dropped(
        &mut pair.sim,
        second,
        PacketAction::Deliver,
        DropReason::StaleDestination,
    );
    pair.right = new;
    let events = pair.submit(original.clone());
    let packet = enqueued(&events, &original);
    receive(&mut pair, packet, &original);
}

fn node_material<Code: CesrCode>(code: Code, raw: &[u8]) -> Matter<'static, Code> {
    MatterBuilder::new()
        .with_code(code)
        .with_raw(raw.to_vec())
        .expect("synthetic node payload is nonempty")
        .build()
        .expect("synthetic node payload has the size required by its code")
}

#[test]
fn unknown_nodes_refuse_exact_originals_without_consuming_a_packet_slot() {
    let mut pair = Pair::new(NonZeroUsize::MIN);
    let original = payload(8);
    let in_topology = pair.right.node().as_ref().as_saider().unwrap();
    let raw = in_topology.raw();
    let digest_alias = Said::from_matter(node_material(DigestCode::SHA2_256, raw));
    let key_alias = BasicPrefix::from_matter(node_material(VerKeyCode::Ed25519, raw));
    let mut out_of_topology: [u8; 32] = raw.try_into().unwrap();
    out_of_topology[28..].copy_from_slice(&8_u32.to_be_bytes());
    let unconfigured = Said::from_matter(node_material(*in_topology.code(), &out_of_topology));
    let unrelated = "EG91dHNpZGUtdGhlLXRvcG9sb2d5AAAAAAAAAAAAAAAA"
        .parse::<NodeAid>()
        .unwrap();
    for node in [
        NodeAid::try_from(Identifier::SelfAddressing(digest_alias)).unwrap(),
        NodeAid::try_from(Identifier::Basic(key_alias)).unwrap(),
        NodeAid::try_from(Identifier::SelfAddressing(unconfigured)).unwrap(),
        unrelated,
    ] {
        let unknown = Endpoint::new(node, pair.right.session().clone());
        let events = submit(&mut pair.sim, LEFT, &unknown, original.clone());
        let [
            ScenarioEvent::Observed {
                observation:
                    Observation::Handoff(Handoff::Refused {
                        datagram,
                        cause: LinkError::UnknownDestination,
                    }),
                ..
            },
        ] = events.as_slice()
        else {
            panic!("unknown route must return the exact datagram: {events:?}");
        };
        assert_same_bytes(datagram, &original);
        assert!(pair.sim.pending().next().is_none());
    }
    let events = pair.submit(original.clone());
    let packet = enqueued(&events, &original);
    receive(&mut pair, packet, &original);
    let debug = format!("{original:?}");
    assert_eq!(debug, "Datagram { .. }");
}

#[test]
fn failed_start_is_offline_and_never_reuses_its_session() {
    let config = Rc::new(RefCell::new(Starts {
        refuse: 1,
        boots: Vec::new(),
    }));
    let mut sim = Sim::new(vec![config.clone(), Rc::default()], NonZeroUsize::MIN)
        .expect("two configured hosts");
    let now = Duration::from_secs(7);
    apply(&mut sim, ScenarioInput::AdvanceMonotonic(now));
    let failed = sim.advance(ScenarioInput::Start(LEFT));
    assert!(matches!(
        failed,
        Err(ScenarioError::Startup {
            host: LEFT,
            cause: Refused
        })
    ));
    let down = sim.advance(ScenarioInput::Crash(LEFT));
    assert!(matches!(down, Err(ScenarioError::AlreadyDown(LEFT))));
    let left = start(&mut sim, LEFT);
    let starts = config.borrow();
    let [failed, succeeded] = starts.boots.as_slice() else {
        panic!("only the permitted start operations called boot");
    };
    assert_eq!(failed.now, now);
    assert_eq!(succeeded.now, now);
    assert_eq!(failed.endpoint.node(), left.node());
    assert_ne!(failed.endpoint.session(), left.session());
    assert_eq!(succeeded.endpoint, left);
}

#[test]
fn the_controller_refuses_unknown_and_already_running_hosts() {
    const UNKNOWN: HostId = HostId::new(2);
    let mut pair = Pair::new(NonZeroUsize::MIN);
    let unknown = pair.sim.advance(ScenarioInput::Start(UNKNOWN));
    assert!(matches!(unknown, Err(ScenarioError::UnknownHost(UNKNOWN))));
    let double_start = pair.sim.advance(ScenarioInput::Start(LEFT));
    assert!(matches!(
        double_start,
        Err(ScenarioError::AlreadyRunning(LEFT))
    ));
}

#[test]
fn clock_regressions_preserve_the_two_clocks_and_ticks_visit_hosts_in_index_order() {
    let mut sim = Sim::new(vec![Rc::default(), Rc::default()], NonZeroUsize::MIN)
        .expect("two configured hosts");
    let right = start(&mut sim, RIGHT);
    let left = start(&mut sim, LEFT);
    let now = Duration::from_secs(7);
    apply(&mut sim, ScenarioInput::AdvanceMonotonic(now));
    let authority = AuthorityTime(4);
    let changed = apply(&mut sim, ScenarioInput::AdvanceAuthority(authority));
    assert!(
        matches!(changed.as_slice(), [ScenarioEvent::AuthorityAdvanced(at)] if *at == authority)
    );
    let rejected_authority = sim.advance(ScenarioInput::AdvanceAuthority(AuthorityTime(3)));
    assert!(matches!(
        rejected_authority,
        Err(ScenarioError::ClockRegression)
    ));
    let rejected_tick = sim.advance(ScenarioInput::AdvanceMonotonic(Duration::ZERO));
    assert!(matches!(rejected_tick, Err(ScenarioError::ClockRegression)));
    let tick = apply(&mut sim, ScenarioInput::AdvanceMonotonic(now));
    let [
        ScenarioEvent::TickAdvanced(at),
        ScenarioEvent::Observed {
            host: LEFT,
            session: first,
            observation:
                Observation::Tick {
                    now: first_at,
                    authority: first_auth,
                },
        },
        ScenarioEvent::Observed {
            host: RIGHT,
            session: second,
            observation:
                Observation::Tick {
                    now: second_at,
                    authority: second_auth,
                },
        },
    ] = tick.as_slice()
    else {
        panic!("running hosts must tick in ascending topology order: {tick:?}");
    };
    assert_eq!(*at, now);
    assert_eq!((*first_at, *first_auth), (now, authority));
    assert_eq!((*second_at, *second_auth), (now, authority));
    assert_eq!(first, left.session());
    assert_eq!(second, right.session());
}

#[test]
fn a_refused_monotonic_regression_leaves_the_packet_clock_intact() {
    let mut pair = Pair::new(NonZeroUsize::MIN);
    let now = Duration::from_secs(7);
    apply(&mut pair.sim, ScenarioInput::AdvanceMonotonic(now));
    let earlier = Duration::from_secs(6);
    let regressed = pair.sim.advance(ScenarioInput::AdvanceMonotonic(earlier));
    assert!(matches!(regressed, Err(ScenarioError::ClockRegression)));
    let datagram = payload(4);
    let events = pair.submit(datagram.clone());
    let id = enqueued(&events, &datagram);
    let invalid = pair
        .sim
        .advance(action(id, PacketAction::Delay { until: earlier }));
    assert!(matches!(invalid, Err(ScenarioError::DelayRegression(packet)) if packet == id));
    receive(&mut pair, id, &datagram);
}

#[test]
fn transport_values_can_cross_threads() {
    fn send_sync_unpin<Value: Send + Sync + Unpin>() {}
    send_sync_unpin::<Endpoint>();
    send_sync_unpin::<Datagram>();
    send_sync_unpin::<Handoff<LinkError>>();
}

proptest! {
    #[test]
    fn every_scheduled_copy_keeps_its_own_ordinal(order in prop::collection::vec(any::<u8>(), 1..9)) {
        let limit = NonZeroUsize::new(order.len()).expect("generated a nonempty schedule");
        let mut pair = Pair::new(limit);
        let original = payload(order[0]);
        let enqueued_events = pair.submit(original.clone());
        let id = enqueued(&enqueued_events, &original);
        let mut deliveries = vec![(order[0], id)];
        for priority in &order[1..] {
            let copy = duplicate(&mut pair.sim, id);
            deliveries.push((*priority, copy));
        }
        let allocated = pair.sim.pending().collect::<Vec<_>>();
        prop_assert_eq!(&allocated, &deliveries.iter().map(|(_, copy)| *copy).collect::<Vec<_>>());
        deliveries.sort_unstable();
        for (_, copy) in deliveries {
            receive(&mut pair, copy, &original);
        }
        prop_assert!(pair.sim.pending().next().is_none());
    }
}
