//! C-06 over separate OS binaries: the host opens a `FjallStore` that holds events its codec
//! cannot replay, and its first restart deploys a corrected release.

use std::path::Path;

use tokio::runtime::Builder;

use super::super::super::peer::{HOST_AID, parity_deployment, parse_aid};
use super::super::durable_ledger::{CodecRelease, Credit};
use super::super::durable_sim::{RECIPIENT_FAMILY, ledger_namespace};
use super::super::fault::{Fault, FaultPlan, Peer, PlacedFault, for_live};
use super::super::law::{
    Attempt, AttemptOrigin, Barrier, C06_RECOVERED_AT_MS, CampaignMethod, ExpectedEpochSpec,
    WakeFired, WakeSubject,
};
use super::super::live_peer::{
    CallBudget, DirectSettlement, LiveCallerCommand, LiveHostCommand, open_store,
};
use super::super::quarantine_runner::{
    C06Report, QuarantineEvidence, RECOVERY_CYCLES, ReminderCycle, SUBJECTS,
};
use super::super::sim_runner::step_delta;
use super::super::wake_subjects::{
    DirectCredit, DrainedReminders, ReminderDrain, ReminderSettlement, seed_subjects,
};
use super::super::{CampaignRunOutcome, CampaignSeed, LiveStep};
use super::{CampaignLine, LiveCluster, PeerApps, next_line};

/// Seed both ledgers in this process and close the store: Fjall locks its directory exclusively.
fn seed_host(directory: &Path) {
    let namespace = ledger_namespace(parity_deployment(), RECIPIENT_FAMILY, &parse_aid(HOST_AID));
    Builder::new_current_thread()
        .build()
        .expect("the seeding runtime starts")
        .block_on(seed_subjects(open_store(directory), namespace));
}

struct SubjectRun {
    cluster: LiveCluster,
    evidence: QuarantineEvidence,
    wakes: Vec<WakeFired>,
}

impl SubjectRun {
    /// Send one credit and record every apply and refusal that the host reports after it.
    fn credit(&mut self, subject: WakeSubject, by: u64, budget: CallBudget) {
        let call = self.cluster.alloc_call();
        self.evidence.sent.insert(call, subject);
        self.cluster.schedule.push(LiveStep::Call(call));
        let caller = &mut self.cluster.peer_mut(Peer::Caller).child;
        caller.send_command(&LiveCallerCommand::CallDirect {
            direct: DirectCredit {
                credit: Credit { call, by },
                subject,
            },
            budget,
        });
        let CampaignLine::DirectSettled(DirectSettlement {
            call: settled,
            reply,
        }) = next_line(caller)
        else {
            panic!("the caller must answer CallDirect with DirectSettled");
        };
        assert_eq!(settled, call, "the caller settled a different call");
        self.cluster.sync_host();
        self.cluster.attempts.push(Attempt {
            call,
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method: CampaignMethod::DurableIncrement(by),
            origin: AttemptOrigin::Authorized,
            outcome: reply.map_or_else(
                |unanswered| unanswered,
                |reply| self.evidence.answered(call, reply),
            ),
        });
    }

    fn drain_reminders(&mut self, subject: WakeSubject) -> Option<ReminderSettlement> {
        let host = &mut self.cluster.peer_mut(Peer::Host).child;
        host.send_command(&LiveHostCommand::DrainReminders {
            subject,
            now_ms: C06_RECOVERED_AT_MS,
        });
        let CampaignLine::RemindersDrained(ReminderDrain { woken, drained }) = next_line(host)
        else {
            panic!("the host must answer DrainReminders with RemindersDrained");
        };
        for wake in woken {
            self.wakes.push(self.evidence.fired(subject, wake));
        }
        let DrainedReminders { settlement, .. } = drained.clone();
        self.evidence.cycles.push(ReminderCycle {
            barrier: Barrier(self.cluster.barrier),
            drained,
        });
        settlement
    }

    /// Execute one fault. The first host restart deploys the corrected release.
    fn execute_fault(&mut self, placed: PlacedFault) {
        // Every credit that already began is recorded under the links that it crossed.
        self.cluster.sync_host();
        let deploys = placed.fault == Fault::Restart(Peer::Host);
        if deploys {
            self.cluster.deploy_codec(CodecRelease::Corrected);
        }
        self.cluster.execute_fault(placed);
        if deploys {
            self.evidence
                .corrected_at
                .get_or_insert(Barrier(self.cluster.barrier));
        }
    }

    /// Credit both ledgers over open links. Under a partition one credit proves the cut.
    fn credit_after(&mut self, fault: Fault, by: u64) {
        if fault == Fault::HealAll {
            self.cluster.record_warm_route();
            for subject in SUBJECTS {
                self.credit(subject, by, CallBudget::Recovery);
            }
        } else if self.cluster.host_rediscoverable() {
            for subject in SUBJECTS {
                self.credit(subject, by, CallBudget::Campaign);
            }
        } else {
            self.credit(WakeSubject::CorruptRecovered, by, CallBudget::Campaign);
        }
    }
}

/// Run C-06 on a host child whose seeded store outlives each restart. `release` is the codec
/// before the first one.
pub(super) fn run_c06(
    seed: CampaignSeed,
    plan: &FaultPlan,
    release: CodecRelease,
) -> CampaignRunOutcome {
    let directory = bombay_durable_drivers::tempdir().expect("create the host ledger directory");
    seed_host(directory.path());
    let apps = PeerApps::Subjects {
        host: directory.path().to_owned(),
        codec: release,
    };
    let mut run = SubjectRun {
        cluster: LiveCluster::boot(seed, apps),
        evidence: QuarantineEvidence::default(),
        wakes: Vec::new(),
    };
    // Before any fault both ledgers must refuse. The cycle claims the ticks that the recovery
    // must deliver, because the dispatcher commits a claim before it delivers.
    for subject in SUBJECTS {
        run.credit(subject, step_delta(seed, 0), CallBudget::Recovery);
        let _settlement = run.drain_reminders(subject);
    }
    let live = for_live(plan);
    for placed in live.faults.iter().copied() {
        run.execute_fault(placed);
        run.credit_after(placed.fault, step_delta(seed, placed.at.0));
    }
    for subject in SUBJECTS {
        for _ in 0..RECOVERY_CYCLES {
            if run.drain_reminders(subject).is_none() {
                break;
            }
        }
    }

    run.cluster.next_barrier();
    run.credit(
        WakeSubject::CorruptRecovered,
        1 + (seed.value % 7),
        CallBudget::Recovery,
    );
    let SubjectRun {
        mut cluster,
        mut evidence,
        wakes,
    } = run;
    let recovery_probe = cluster.attempts.pop().expect("the recovery probe settles");
    evidence.refused = core::mem::take(&mut cluster.quarantined);
    let mut transcript = cluster
        .finish_transcript(live.sim_only, recovery_probe)
        .transcript;
    transcript.wakes = wakes;
    let report = C06Report {
        transcript,
        evidence,
    };
    let scenario_check = report.verify();
    CampaignRunOutcome {
        transcript: report.transcript,
        scenario_check,
    }
}
