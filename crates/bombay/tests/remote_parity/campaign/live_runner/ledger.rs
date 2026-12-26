//! C-05 over separate OS binaries: the caller crashes between its durable commit on `FjallStore`
//! and the relay of the outbox intent, and a later caller generation relays it.

use std::collections::{BTreeMap, BTreeSet};

use super::super::durable_evidence::{Credit, DrainedOutbox, DurableEvidence, RelayBacklog};
use super::super::fault::{Fault, FaultPlan, Peer, for_live};
use super::super::law::{
    Attempt, AttemptOrigin, CallId, CallerOutcome, CampaignMethod, CampaignTranscript,
    ExpectedEpochSpec,
};
use super::super::live_peer::{CallBudget, LiveCallerCommand, LiveHostCommand, SettledRead};
use super::super::sim_runner::step_delta;
use super::super::{CampaignSeed, LiveStep};
use super::{CampaignLine, LiveCluster, PeerApps, next_line};

/// The authority time of each relay cycle advances by this much, past every retry backoff.
const DRAIN_STEP_MS: u64 = 1_000;
/// Relay cycles after the heal, as on SIM.
const BACKLOG_CYCLES: u32 = 32;
/// Relay cycles that the recovery probe may need once the backlog is empty.
const PROBE_CYCLES: u32 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CallProgress {
    AwaitingRelay,
    /// The recipient confirmed its commit; the caller still reads the value.
    AwaitingRead,
}

#[derive(Clone, Copy, Debug)]
struct OpenCall {
    by: u64,
    progress: CallProgress,
}

struct LedgerRun {
    cluster: LiveCluster,
    open: BTreeMap<CallId, OpenCall>,
    /// Committed calls of every caller generation whose acknowledgement has not crossed back.
    unacknowledged: BTreeSet<CallId>,
    drains: Vec<DrainedOutbox>,
    now_ms: u64,
}

impl LedgerRun {
    fn settle(&mut self, call: CallId, outcome: CallerOutcome) {
        let open = self.open.remove(&call).expect("only an open call settles");
        self.cluster.attempts.push(Attempt {
            call,
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::DurableIncrement(open.by),
            origin: AttemptOrigin::Authorized,
            outcome,
        });
    }

    /// The process that saw a confirmation is gone, so each call it left open is uncertain.
    fn settle_open_as_uncertain(&mut self) {
        let open: Vec<CallId> = self.open.keys().copied().collect();
        for call in open {
            self.settle(call, CallerOutcome::Uncertain);
        }
    }

    fn caller_line(&mut self, command: &LiveCallerCommand) -> CampaignLine {
        let caller = &mut self.cluster.peer_mut(Peer::Caller).child;
        caller.send_command(command);
        next_line(caller)
    }

    /// Commit one credit and its outbox intent on the caller; nothing is relayed yet.
    fn commit(&mut self, by: u64) -> CallId {
        let call = self.cluster.alloc_call();
        self.cluster.schedule.push(LiveStep::Call(call));
        self.open.insert(
            call,
            OpenCall {
                by,
                progress: CallProgress::AwaitingRelay,
            },
        );
        self.unacknowledged.insert(call);
        let line = self.caller_line(&LiveCallerCommand::CommitDurable(Credit { call, by }));
        assert_eq!(
            line,
            CampaignLine::DurableCommitted(call),
            "the caller must confirm its commit"
        );
        call
    }

    /// One relay cycle, every apply that the host reports, every acknowledgement that settled a
    /// row, then one read per confirmed call.
    fn relay_and_read(&mut self, budget: CallBudget) {
        self.now_ms = self
            .now_ms
            .checked_add(DRAIN_STEP_MS)
            .expect("campaign authority time fits in u64");
        let command = LiveCallerCommand::DrainOutbox {
            now_ms: self.now_ms,
        };
        let CampaignLine::OutboxDrained(drain) = self.caller_line(&command) else {
            panic!("the caller must answer DrainOutbox with OutboxDrained");
        };
        self.drains.push(drain.drained);
        for (call, open) in &mut self.open {
            if open.progress == CallProgress::AwaitingRelay && !drain.pending.contains(call) {
                open.progress = CallProgress::AwaitingRead;
            }
        }
        self.cluster.sync_host();
        let settled = self
            .unacknowledged
            .extract_if(.., |call| !drain.pending.contains(call));
        self.cluster
            .schedule
            .extend(settled.map(LiveStep::DurableAcknowledged));
        let awaiting: Vec<CallId> = self
            .open
            .iter()
            .filter(|(_, open)| open.progress == CallProgress::AwaitingRead)
            .map(|(call, _)| *call)
            .collect();
        for call in awaiting {
            let command = LiveCallerCommand::ReadSettled { call, budget };
            let CampaignLine::SettledRead(SettledRead {
                call: read_call,
                read,
            }) = self.caller_line(&command)
            else {
                panic!("the caller must answer ReadSettled with SettledRead");
            };
            assert_eq!(read_call, call, "the caller read a different call");
            // A confirmed call without a value stays open, so it can never complete.
            if let Ok(Some(value)) = read {
                self.settle(call, CallerOutcome::Completed(value));
                self.cluster.schedule.push(LiveStep::DurableConfirmed(call));
            }
        }
    }

    /// The host advertises its outbox again. A discovery push is `CongestionControl::Drop`, and
    /// a caller that kept the advertisement published before `expose_outbox` refuses every relay
    /// as `ProtocolNotAdvertised` without pulling a fresh one.
    fn republish(&mut self) {
        self.cluster
            .send_host_synced(LiveHostCommand::RepublishDiscovery);
        self.cluster.schedule.push(LiveStep::DiscoveryRepublished);
    }

    /// Relay after the heal until no row and no read is open, advertising the outbox again
    /// before each cycle that follows a backlog.
    fn drain_backlog(&mut self) {
        for _ in 0..BACKLOG_CYCLES {
            let remaining = self.drains.last().map(|last| last.remaining);
            if remaining == Some(0) && self.open.is_empty() {
                return;
            }
            if remaining != Some(0) {
                self.republish();
            }
            self.relay_and_read(CallBudget::Campaign);
        }
    }

    /// The calls that the recipient ledger settled, read after the last restart.
    fn recovered(&mut self) -> Vec<CallId> {
        let host = &mut self.cluster.peer_mut(Peer::Host).child;
        host.send_command(&LiveHostCommand::ReportLedger);
        let CampaignLine::LedgerSettled(recovered) = next_line(host) else {
            panic!("the host must answer ReportLedger with LedgerSettled");
        };
        recovered
    }
}

/// Run C-05 on caller and host children that keep their ledgers in two fresh directories.
pub(super) fn run_c05(seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
    let caller_dir = bombay_durable_drivers::tempdir().expect("create the caller ledger directory");
    let host_dir = bombay_durable_drivers::tempdir().expect("create the host ledger directory");
    let apps = PeerApps::Ledgers {
        caller: caller_dir.path().to_owned(),
        host: host_dir.path().to_owned(),
    };
    let mut run = LedgerRun {
        cluster: LiveCluster::boot(seed, apps),
        open: BTreeMap::new(),
        unacknowledged: BTreeSet::new(),
        drains: Vec::new(),
        now_ms: 0,
    };
    let live = for_live(plan);
    for placed in live.faults.iter().copied() {
        let by = step_delta(seed, placed.at.0);
        // Every apply that already began is recorded under the links it crossed, before the
        // fault changes them or a commit precedes the fault.
        run.cluster.sync_host();
        if placed.fault.crashes_caller() {
            let _crashed = run.commit(by);
            run.cluster.execute_fault(placed);
            run.settle_open_as_uncertain();
        } else {
            run.cluster.execute_fault(placed);
            let _call = run.commit(by);
        }
        if placed.fault == Fault::HealAll {
            run.cluster.record_warm_route();
            run.republish();
        }
        run.relay_and_read(CallBudget::Campaign);
    }
    run.drain_backlog();
    let open_after_heal: Vec<CallId> = run.open.keys().copied().collect();
    let durable_after_recovery = run.recovered();
    run.settle_open_as_uncertain();

    run.cluster.next_barrier();
    let probe = run.commit(1 + (seed.value % 7));
    for _ in 0..PROBE_CYCLES {
        if !run.open.contains_key(&probe) {
            break;
        }
        run.relay_and_read(CallBudget::Recovery);
    }
    run.settle_open_as_uncertain();
    let recovery_probe = run
        .cluster
        .attempts
        .pop()
        .expect("the recovery probe settles");
    assert_eq!(
        recovery_probe.call, probe,
        "the recovery probe settles last"
    );

    let LedgerRun {
        cluster, drains, ..
    } = run;
    let evidence = DurableEvidence::Relay(RelayBacklog {
        drains,
        open_after_heal,
    });
    let mut transcript = cluster.finish_transcript(live.sim_only, recovery_probe, Some(evidence));
    transcript.durable_after_recovery = durable_after_recovery;
    transcript
}
