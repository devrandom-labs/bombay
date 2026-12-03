use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::time::Duration;

use proptest::collection::vec;
use proptest::option;
use proptest::prelude::{Just, Strategy, prop_oneof};
use proptest::strategy::ValueTree;
use proptest::test_runner::{Config as RunnerConfig, RngAlgorithm, TestRng, TestRunner};
use serde::{Deserialize, Serialize};

use super::actor::AttemptId;
use super::identity::GRANT_EXPIRY;
use super::oracle::{Assessment, Cut, Failure, Law, Milestone, Mismatch, Subject, check};
use super::runner::{Fixture, run};
use super::script::{
    ACTION_LIMIT, Action, ActionId, Attempt, BootRef, GROUP_STRIDE, Link, NetworkAction,
    PacketLabel, Scenario, ScheduledAction, ScriptError,
};
use super::trace::{
    BindingRow, Boot, EffectRow, Observation, PacketEvent, PacketRow, Refusal, Stage, Trace,
};

pub(super) const VERSION: u16 = 1;
pub(super) const GENERATOR: u16 = 1;
pub(super) const BUDGET: usize = 256;
pub(super) const CALLER: u32 = 0;
pub(super) const RECEIVER: u32 = 1;
const SLOTS: usize = 8;
const ATTEMPTS_PER_GROUP: u32 = 4;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Seed {
    pub(super) value: u64,
    pub(super) cases: NonZeroU32,
}

impl Seed {
    fn rng(self) -> TestRng {
        let word = self.value.to_le_bytes();
        let mut bytes = [0; 32];
        for chunk in bytes.chunks_exact_mut(word.len()) {
            chunk.copy_from_slice(&word);
        }
        TestRng::from_seed(RngAlgorithm::ChaCha, &bytes)
    }
}

/// A self-contained failing artifact: replaying it needs no seed state or RNG.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Replay {
    pub(super) version: u16,
    pub(super) generator: u16,
    pub(super) fixture: Fixture,
    pub(super) seed: Seed,
    pub(super) scenario: Scenario,
    pub(super) failure: Failure,
    pub(super) trace: Trace,
}

#[derive(Debug)]
pub(super) enum SeededRun {
    Passed {
        exercised: BTreeSet<Cut>,
    },
    Failed(Box<Replay>),
    Incomplete {
        scenario: Scenario,
        trace: Trace,
        missing: BTreeSet<Cut>,
    },
}

pub(super) struct FailingCase<Tree> {
    pub(super) fixture: Fixture,
    pub(super) seed: Seed,
    pub(super) tree: Tree,
    pub(super) trace: Trace,
    pub(super) failure: Failure,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum ReplayError {
    #[error("invalid schedule")]
    Script(#[from] ScriptError),
    #[error("invalid replay artifact")]
    Json(#[from] serde_json::Error),
    #[error("proptest could not generate a scenario: {0}")]
    Generation(String),
    #[error("two fresh topologies produced different traces")]
    Nondeterministic,
    #[error("unsupported replay format version")]
    Version,
    #[error("the artifact did not reproduce its failure and trace")]
    NotReproduced,
    #[error("the failing case lacks its cut's causal anchors")]
    Unanchored,
    #[error("the shrink budget ran out before the deletion fixed point")]
    Exhausted(Box<Replay>),
}

/// One legal action group of the generated two-host request workload.
#[derive(Clone, Copy, Debug)]
pub(super) enum Group {
    Request,
    Lost,
    Delayed(u8),
    Reordered,
    Duplicated,
    Partitioned,
    ReceiptLost,
    CrashBeforeAdmission,
    CrashAfterEffect,
    CrashAfterReply,
    StaleRoute,
    Rotated,
    Tick(u8),
}

/// The authority change that ends a generated workload, since neither can be undone.
#[derive(Clone, Copy, Debug)]
pub(super) enum Ending {
    Open,
    Revoked,
    Expired,
}

const GROUPS: u8 = 13;

fn group() -> impl Strategy<Value = Group> {
    (0..GROUPS, 1_u8..=6).prop_map(|(kind, seconds)| match kind {
        0 => Group::Request,
        1 => Group::Lost,
        2 => Group::Delayed(seconds),
        3 => Group::Reordered,
        4 => Group::Duplicated,
        5 => Group::Partitioned,
        6 => Group::ReceiptLost,
        7 => Group::CrashBeforeAdmission,
        8 => Group::CrashAfterEffect,
        9 => Group::CrashAfterReply,
        10 => Group::StaleRoute,
        11 => Group::Rotated,
        _ => Group::Tick(seconds),
    })
}

/// Slot positions are the group labels, so deleting a group never renumbers the others.
pub(super) fn scenarios() -> impl Strategy<Value = Scenario> {
    let ending = prop_oneof![
        Just(Ending::Open),
        Just(Ending::Revoked),
        Just(Ending::Expired)
    ];
    (vec(option::of(group()), SLOTS), ending).prop_map(|(slots, ending)| expand(&slots, ending))
}

pub(super) fn expand(slots: &[Option<Group>], ending: Ending) -> Scenario {
    let mut schedule = Schedule::new();
    for (label, group) in (1..).zip(slots) {
        if let Some(group) = group {
            schedule.try_group(label, |schedule| schedule.group(*group));
        }
    }
    let label = u32::try_from(slots.len())
        .ok()
        .and_then(|slots| slots.checked_add(1))
        .expect("bounded slot count");
    schedule.try_group(label, |schedule| schedule.ending(ending));
    schedule.scenario()
}

/// Expands groups into authored actions over a model of the authored boots and clock.
#[derive(Clone)]
pub(super) struct Schedule {
    actions: Vec<ScheduledAction>,
    now: Duration,
    caller: BootRef,
    receiver: BootRef,
    group: u32,
    offset: u32,
}

impl Schedule {
    pub(super) fn new() -> Self {
        let mut schedule = Self {
            actions: Vec::new(),
            now: Duration::ZERO,
            caller: boot(CALLER, ActionId(0)),
            receiver: boot(RECEIVER, ActionId(0)),
            group: 0,
            offset: 0,
        };
        schedule.caller = schedule.start(CALLER);
        schedule.receiver = schedule.start(RECEIVER);
        schedule
    }

    pub(super) fn scenario(self) -> Scenario {
        Scenario {
            host_count: 2,
            actions: self.actions,
        }
    }

    pub(super) fn try_group(&mut self, label: u32, build: impl FnOnce(&mut Self)) {
        let mut candidate = self.clone();
        candidate.group = label;
        candidate.offset = 0;
        build(&mut candidate);
        if candidate.actions.len() <= ACTION_LIMIT {
            *self = candidate;
        }
    }

    pub(super) fn push(&mut self, action: Action) -> ActionId {
        let offset = self
            .group
            .checked_mul(GROUP_STRIDE)
            .expect("bounded labels");
        let id = ActionId(offset.checked_add(self.offset).expect("bounded labels"));
        self.offset = self.offset.checked_add(1).expect("bounded group");
        self.actions.push(ScheduledAction { id, action });
        id
    }

    pub(super) fn attempt(&self, index: u32) -> AttemptId {
        let id = self
            .group
            .checked_mul(ATTEMPTS_PER_GROUP)
            .and_then(|base| base.checked_add(index))
            .and_then(|id| u8::try_from(id).ok())
            .expect("attempt labels fit the fixture marker byte");
        AttemptId(id)
    }

    fn start(&mut self, host: u32) -> BootRef {
        let started_by = self.push(Action::Start(host));
        self.push(Action::Rehost(host));
        boot(host, started_by)
    }

    pub(super) fn restart(&mut self) {
        self.push(Action::Crash(RECEIVER));
        self.receiver = self.start(RECEIVER);
    }

    pub(super) fn submit(&mut self, id: AttemptId, sequence: u64) -> PacketLabel {
        let receiver = self.receiver;
        self.submit_to(id, sequence, receiver)
    }

    fn submit_to(&mut self, id: AttemptId, sequence: u64, receiver: BootRef) -> PacketLabel {
        let send = self.push(Action::Submit(Attempt {
            id,
            from: self.caller,
            route: receiver,
            target: receiver,
            sequence,
        }));
        PacketLabel { send, copy: 0 }
    }

    pub(super) fn network(&mut self, packet: PacketLabel, operation: NetworkAction) {
        self.push(Action::Network { packet, operation });
    }

    pub(super) fn deliver(&mut self, packet: PacketLabel) {
        self.network(packet, NetworkAction::Deliver);
    }

    pub(super) fn delay(&mut self, packet: PacketLabel, seconds: u8) {
        let until = self
            .now
            .checked_add(Duration::from_secs(u64::from(seconds)))
            .expect("bounded virtual time");
        self.network(packet, NetworkAction::Delay { until });
        self.tick_to(until);
    }

    pub(super) fn tick_to(&mut self, now: Duration) {
        self.now = now;
        self.push(Action::Time(now));
    }

    pub(super) fn copy(&mut self, original: PacketLabel) -> PacketLabel {
        let duplicate = PacketLabel {
            send: original.send,
            copy: original.copy.checked_add(1).expect("bounded copies"),
        };
        self.push(Action::Copy {
            original,
            duplicate,
        });
        duplicate
    }

    pub(super) fn publish(&mut self, id: AttemptId) -> PacketLabel {
        self.push(Action::ObserveEffect(id));
        let send = self.push(Action::Publish(id));
        PacketLabel { send, copy: 0 }
    }

    fn reply(&mut self, id: AttemptId) {
        self.push(Action::Admit(id));
        let reply = self.publish(id);
        self.deliver(reply);
        self.push(Action::AcceptReply(id));
    }

    fn refused(&mut self, id: AttemptId, change: Action) {
        let sent = self.submit(id, sequence(id));
        self.deliver(sent);
        self.push(change);
        self.push(Action::Admit(id));
        self.push(Action::Expire(id));
    }

    fn group(&mut self, group: Group) {
        let first = self.attempt(0);
        match group {
            Group::Request => self.request(first),
            Group::Lost => {
                let sent = self.submit(first, sequence(first));
                self.network(sent, NetworkAction::Drop);
                self.push(Action::Expire(first));
            }
            Group::Delayed(seconds) => {
                let sent = self.submit(first, sequence(first));
                self.delay(sent, seconds);
                self.deliver(sent);
                self.reply(first);
            }
            Group::Reordered => self.reordered(first, self.attempt(1)),
            Group::Duplicated => {
                let sent = self.submit(first, sequence(first));
                let copy = self.copy(sent);
                self.deliver(sent);
                self.deliver(copy);
                self.push(Action::Admit(first));
                self.reply(first);
            }
            Group::Partitioned => {
                self.link(Link::Partitioned);
                let sent = self.submit(first, sequence(first));
                self.deliver(sent);
                self.link(Link::Connected);
                self.push(Action::Expire(first));
            }
            Group::ReceiptLost => {
                self.push(Action::ReceiptLoss {
                    from: CALLER,
                    to: RECEIVER,
                });
                self.request(first);
            }
            Group::CrashBeforeAdmission => {
                let sent = self.submit(first, sequence(first));
                self.deliver(sent);
                self.push(Action::Crash(RECEIVER));
                self.push(Action::Expire(first));
                self.receiver = self.start(RECEIVER);
            }
            Group::CrashAfterEffect => self.crash_after_effect(first, self.attempt(1)),
            Group::CrashAfterReply => {
                self.request(first);
                self.restart();
            }
            Group::StaleRoute => {
                let old = self.receiver;
                self.restart();
                let sent = self.submit_to(first, sequence(first), old);
                self.deliver(sent);
                self.push(Action::Expire(first));
            }
            Group::Rotated => self.refused(first, Action::Rotate(CALLER)),
            Group::Tick(seconds) => {
                let now = self
                    .now
                    .checked_add(Duration::from_secs(u64::from(seconds)))
                    .expect("bounded virtual time");
                self.tick_to(now);
            }
        }
    }

    fn ending(&mut self, ending: Ending) {
        let first = self.attempt(0);
        match ending {
            Ending::Open => {}
            Ending::Revoked => self.refused(first, Action::Revoke(RECEIVER)),
            Ending::Expired => self.refused(first, Action::Authority(GRANT_EXPIRY.0)),
        }
    }

    pub(super) fn request(&mut self, id: AttemptId) {
        let sent = self.submit(id, sequence(id));
        self.deliver(sent);
        self.reply(id);
    }

    fn reordered(&mut self, first: AttemptId, second: AttemptId) {
        let early = self.submit(first, sequence(first));
        let late = self.submit(second, sequence(second));
        self.deliver(late);
        self.deliver(early);
        self.push(Action::Admit(first));
        self.push(Action::Admit(second));
        let replies = [first, second].map(|id| self.publish(id));
        for reply in replies {
            self.deliver(reply);
        }
        self.push(Action::AcceptReply(first));
        self.push(Action::AcceptReply(second));
    }

    fn crash_after_effect(&mut self, first: AttemptId, rebound: AttemptId) {
        let sent = self.submit(first, sequence(first));
        self.deliver(sent);
        self.push(Action::Admit(first));
        self.push(Action::ObserveEffect(first));
        self.push(Action::Crash(RECEIVER));
        self.push(Action::Expire(first));
        self.receiver = self.start(RECEIVER);
        let resent = self.submit(rebound, sequence(first));
        self.deliver(resent);
        self.reply(rebound);
    }

    fn link(&mut self, state: Link) {
        self.push(Action::Link {
            from: CALLER,
            to: RECEIVER,
            state,
        });
    }
}

const fn boot(host: u32, started_by: ActionId) -> BootRef {
    BootRef { host, started_by }
}

pub(super) fn sequence(id: AttemptId) -> u64 {
    u64::from(id.0)
}

/// Generate the seed's cases in order, retaining each case's proptest value tree.
pub(super) fn generate(
    seed: Seed,
) -> Result<Vec<impl ValueTree<Value = Scenario> + use<>>, ReplayError> {
    let mut runner = TestRunner::new_with_rng(RunnerConfig::default(), seed.rng());
    let strategy = scenarios();
    (0..seed.cases.get())
        .map(|_| {
            strategy
                .new_tree(&mut runner)
                .map_err(|reason| ReplayError::Generation(reason.to_string()))
        })
        .collect()
}

/// Execute on two fresh topologies and require identical canonical trace JSON.
pub(super) fn run_twice(fixture: Fixture, scenario: &Scenario) -> Result<Trace, ReplayError> {
    let first = run(fixture, scenario)?;
    let second = run(fixture, scenario)?;
    if serde_json::to_string(&first)? != serde_json::to_string(&second)? {
        return Err(ReplayError::Nondeterministic);
    }
    Ok(first)
}

pub(super) fn run_seeded(fixture: Fixture, seed: Seed) -> Result<SeededRun, ReplayError> {
    let mut exercised = BTreeSet::new();
    for tree in generate(seed)? {
        let scenario = tree.current();
        let trace = run_twice(fixture, &scenario)?;
        match check(&scenario, &trace) {
            Assessment::Passed { exercised: cuts } => exercised.extend(cuts),
            Assessment::Incomplete { missing } => {
                return Ok(SeededRun::Incomplete {
                    scenario,
                    trace,
                    missing,
                });
            }
            Assessment::Violated(violation) => {
                let case = FailingCase {
                    fixture,
                    seed,
                    tree,
                    trace,
                    failure: violation.failure,
                };
                return shrink(case).map(|replay| SeededRun::Failed(Box::new(replay)));
            }
        }
    }
    Ok(SeededRun::Passed { exercised })
}

struct Candidate {
    scenario: Scenario,
    trace: Trace,
}

/// The shared deterministic candidate budget of one shrink.
struct Budget(usize);

impl Budget {
    fn spend(&mut self) -> bool {
        self.0.checked_sub(1).is_some_and(|left| {
            self.0 = left;
            true
        })
    }
}

/// Shrink through the retained proptest tree, then delete single groups to a fixed point.
///
/// Every candidate runs on a fresh topology and is kept only when the exact failure
/// key and its causal anchors recur.
pub(super) fn shrink(
    case: FailingCase<impl ValueTree<Value = Scenario>>,
) -> Result<Replay, ReplayError> {
    let FailingCase {
        fixture,
        seed,
        mut tree,
        trace,
        failure,
    } = case;
    let artifact = |best: Candidate| Replay {
        version: VERSION,
        generator: GENERATOR,
        fixture,
        seed,
        scenario: best.scenario,
        failure,
        trace: best.trace,
    };
    let mut best = Candidate {
        scenario: tree.current(),
        trace,
    };
    if !anchored(&best.scenario, &best.trace, failure) {
        return Err(ReplayError::Unanchored);
    }
    let mut budget = Budget(BUDGET);
    let mut moved = tree.simplify();
    while moved {
        if !budget.spend() {
            return Err(ReplayError::Exhausted(Box::new(artifact(best))));
        }
        let scenario = tree.current();
        moved = match reproduce(fixture, &scenario, failure)? {
            Some(trace) => {
                // The tree keeps simplifying; the artifact keeps the smallest reproduced schedule.
                if scenario.actions.len() <= best.scenario.actions.len() {
                    best = Candidate { scenario, trace };
                }
                tree.simplify()
            }
            None => tree.complicate(),
        };
    }
    'search: loop {
        for group in best.scenario.groups() {
            if !budget.spend() {
                return Err(ReplayError::Exhausted(Box::new(artifact(best))));
            }
            let scenario = best.scenario.without_group(group);
            if let Some(trace) = reproduce(fixture, &scenario, failure)? {
                best = Candidate { scenario, trace };
                continue 'search;
            }
        }
        return Ok(artifact(best));
    }
}

fn reproduce(
    fixture: Fixture,
    scenario: &Scenario,
    failure: Failure,
) -> Result<Option<Trace>, ReplayError> {
    if scenario.validate().is_err() {
        return Ok(None);
    }
    let trace = run_twice(fixture, scenario)?;
    let recurred = matches!(
        check(scenario, &trace),
        Assessment::Violated(violation) if violation.failure == failure
    );
    Ok((recurred && anchored(scenario, &trace, failure)).then_some(trace))
}

/// The independent causal evidence a failure needs, in order, through its failing row.
fn anchored(scenario: &Scenario, trace: &Trace, failure: Failure) -> bool {
    let present = !failure.action.authored()
        || scenario
            .actions
            .iter()
            .any(|action| action.id == failure.action);
    present
        && match (failure.law, failure.mismatch, failure.subject) {
            (
                Law::ReplayLifetime,
                Mismatch::Missing(Milestone::Reservation),
                Subject::Attempt(attempt),
            ) if failure.cut == Cut::Restart => {
                if refused_replay(trace, failure.action, attempt) {
                    retained(trace, failure.action, attempt)
                } else {
                    admitted_unreserved(trace, failure.action, attempt)
                }
            }
            (
                Law::NoDoubleEffect,
                Mismatch::Repeated(Milestone::Effect),
                Subject::Attempt(attempt),
            ) => repeated_effect(trace, failure.action, attempt),
            (
                Law::PacketAccounting,
                Mismatch::Missing(Milestone::Terminal),
                Subject::Packet(packet),
            ) if failure.cut == Cut::Loss => dropped(scenario, trace, failure.action, packet),
            _ => true,
        }
}

/// Whether the failing observation is a `Replayed` refusal rather than an unreserved admission.
fn refused_replay(trace: &Trace, action: ActionId, attempt: AttemptId) -> bool {
    trace.rows.iter().any(|row| {
        row.action == action
            && matches!(&row.observation, Observation::Admission(admission)
                if admission.attempt == attempt && admission.stage == Stage::Refused(Refusal::Replayed))
    })
}

/// A mailbox admission without its reservation is anchored by that admission row.
fn admitted_unreserved(trace: &Trace, action: ActionId, attempt: AttemptId) -> bool {
    trace.rows.iter().any(|row| {
        row.action == action
            && matches!(&row.observation, Observation::Admission(admission)
                if admission.attempt == attempt && matches!(admission.stage, Stage::Mailbox(_)))
    })
}

/// An omitted drop is anchored by the authored drop of a copy enqueued before it.
fn dropped(scenario: &Scenario, trace: &Trace, action: ActionId, packet: PacketLabel) -> bool {
    let authored = scenario.actions.iter().any(|scheduled| {
        scheduled.id == action
            && scheduled.action
                == Action::Network {
                    packet,
                    operation: NetworkAction::Drop,
                }
    });
    let position = scenario.position(action);
    let enqueued = trace.rows.iter().any(|row| {
        scenario.position(row.action) < position
            && matches!(&row.observation, Observation::Packet(PacketRow {
                packet: actual,
                event: PacketEvent::Enqueued { .. } | PacketEvent::Copied { .. },
                ..
            }) if *actual == packet)
    });
    authored && enqueued
}

/// A repeated effect is anchored by an earlier effect of the same caller and
/// sequence in the same boot, before the failing effect row.
fn repeated_effect(trace: &Trace, action: ActionId, attempt: AttemptId) -> bool {
    let mut earlier: Vec<&EffectRow> = Vec::new();
    for row in &trace.rows {
        let Observation::Effect(effect) = &row.observation else {
            continue;
        };
        if row.action == action && effect.attempt == attempt {
            return earlier.iter().any(|seen| {
                seen.boot == effect.boot
                    && seen.caller == effect.caller
                    && seen.sequence == effect.sequence
            });
        }
        earlier.push(effect);
    }
    false
}

/// A refused rebound needs a reservation of the same caller and sequence in an earlier,
/// crashed boot of the same host, and the refused copy must itself have been verified.
fn retained(trace: &Trace, action: ActionId, attempt: AttemptId) -> bool {
    let mut verified: BTreeMap<ActionId, BindingRow> = BTreeMap::new();
    let mut reserved: Vec<Reservation> = Vec::new();
    let mut crashed: BTreeSet<&Boot> = BTreeSet::new();
    for row in &trace.rows {
        match &row.observation {
            Observation::Crashed(boot) => {
                crashed.insert(boot);
            }
            Observation::Admission(admission) => match &admission.stage {
                Stage::Verified(binding) => {
                    verified.insert(row.action, binding.clone());
                }
                Stage::Reserved => {
                    if let Some(binding) = verified.get(&row.action) {
                        reserved.push(Reservation {
                            boot: admission.boot.clone(),
                            caller: binding.caller.clone(),
                            sequence: binding.sequence,
                        });
                    }
                }
                Stage::Refused(Refusal::Replayed)
                    if row.action == action && admission.attempt == attempt =>
                {
                    let Some(binding) = verified.get(&row.action) else {
                        return false;
                    };
                    return reserved.iter().any(|earlier| {
                        earlier.boot.host == admission.boot.host
                            && earlier.boot != admission.boot
                            && crashed.contains(&earlier.boot)
                            && earlier.caller == binding.caller
                            && earlier.sequence == binding.sequence
                    });
                }
                _ => {}
            },
            _ => {}
        }
    }
    false
}

struct Reservation {
    boot: Boot,
    caller: String,
    sequence: u64,
}

/// Re-run an artifact on fresh topologies and require its exact failure and trace.
pub(super) fn replay_json(input: &[u8]) -> Result<Replay, ReplayError> {
    let recorded: Replay = serde_json::from_slice(input)?;
    // The generator version is seed provenance; an expanded schedule replays without it.
    if recorded.version != VERSION {
        return Err(ReplayError::Version);
    }
    let trace = run_twice(recorded.fixture, &recorded.scenario)?;
    let Assessment::Violated(violation) = check(&recorded.scenario, &trace) else {
        return Err(ReplayError::NotReproduced);
    };
    if violation.failure != recorded.failure || trace != recorded.trace {
        return Err(ReplayError::NotReproduced);
    }
    Ok(recorded)
}
