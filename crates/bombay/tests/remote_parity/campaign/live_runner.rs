//! Separate-OS-binary mutual-TLS Zenoh campaign orchestrator (`#486` Decision 6).
//!
//! Every peer is a client of one router child. Partitions and directed cuts SIGKILL the
//! router and respawn it with the [`RouterPolicy`] rendered from the current cut set (real
//! TCP link drop and reconnect), restarts SIGKILL and respawn the peer and re-render the
//! router ACL for its fresh `ZenohId`, and no command is released before `RouterReady`.

#[cfg(feature = "durable")]
mod ledger;
#[cfg(feature = "durable")]
mod quarantine;

use core::num::NonZeroU64;
use std::collections::{BTreeMap, BTreeSet};
#[cfg(feature = "durable")]
use std::path::PathBuf;

use super::super::network_support::certificates::directory as certs_directory;
use super::super::zenoh_runner::{ChildGuard, allocate_unique_localhost_addr};
use super::artifact::DEFAULT_CAMPAIGN_SEED;
#[cfg(feature = "durable")]
use super::durable_ledger::CodecRelease;
use super::fault::{
    AclBlock, AclDirection, DirectedLink, DistinctPair, Fault, FaultPlan, HEAL_ALL_STEP, Peer,
    PlacedFault, RestrictedAcl, RouterPolicy, SkeletonStep, for_live,
};
#[cfg(feature = "durable")]
use super::law::HostRefusal;
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignMethod,
    CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence, PreSendRefusal, Refusal,
    RouterRerender, TimelineEvent, TimelineEventKind,
};
use super::live_peer::{
    CallBudget, CampaignLine, CampaignPeerReady, CampaignRole, ENV_ADDR, ENV_CERTS, ENV_ROLE,
    HostLaunch, HostObservedRefusal, LINE_PREFIX, LiveCall, LiveCallerCommand, LiveHostCommand,
    LiveRouterCommand, RouterAwait, SaturateMode, host_routes,
};
#[cfg(feature = "durable")]
use super::live_peer::{
    LedgerHostLaunch, SubjectHostLaunch, ledger_host_routes, subject_host_routes,
};
#[cfg(feature = "durable")]
use super::quarantine_runner::RefusedCredit;
use super::sim_runner::step_delta;
#[cfg(feature = "durable")]
use super::wake_subjects::StoppedCredit;
use super::{
    CampaignCase, CampaignRunOutcome, CampaignRunner, CampaignSeed, LiveIdentity, LiveStep,
    OsIsolation, PeerGeneration, RouteWarmth, SchemaProbe, Substrate,
};

const CHILD_TEST_NAME: &str = "remote_adapter::parity::campaign::campaign_live_peer";
const SCHEMA_V1: NonZeroU64 = NonZeroU64::MIN;
/// Bounded repeats of a lost schema push; see `PUSH_CONVERGENCE_BOUND` in `live_peer.rs`.
const SCHEMA_PUSH_REPEATS: u8 = 2;
const SCHEMA_V2: NonZeroU64 = match NonZeroU64::new(2) {
    Some(version) => version,
    None => panic!("schema version 2 is nonzero"),
};

/// Live cases this runner drives; the rest land with Steps 4 and 5.
#[must_use]
pub(super) const fn supports_case(case: CampaignCase) -> bool {
    match case {
        CampaignCase::RevocationDuringSaturatedWait
        | CampaignCase::ShutdownDuringPendingRemoteAndDurable
        | CampaignCase::RollingVersionSkew
        | CampaignCase::InvalidIdentityAndAbsentActorFlood => true,
        CampaignCase::CrashBetweenCommitAndRelay
        | CampaignCase::IncompatiblePersistedStateAndMissedWake => cfg!(feature = "durable"),
        CampaignCase::CommitThenCrashDuringRelocation
        | CampaignCase::PartitionSplitBrainAttempt
        | CampaignCase::DuplicateNodeKeyMount
        | CampaignCase::StaleBackupRestore => false,
    }
}

/// Separate-OS-binary mTLS Zenoh implementation of [`CampaignRunner`].
pub(super) struct CampaignLiveRunner;

impl CampaignLiveRunner {
    /// Run `plan` over separate OS binaries; every post-`HealAll` warm-up read is a schedule
    /// step, so [`judge`](super::law::judge) reports a cold route from the stored transcript.
    pub(super) fn run_checked(seed: CampaignSeed, plan: &FaultPlan) -> CampaignRunOutcome {
        assert!(
            supports_case(seed.case),
            "live campaign runner does not drive {:?} yet",
            seed.case
        );
        #[cfg(feature = "durable")]
        if seed.case == CampaignCase::CrashBetweenCommitAndRelay {
            return ledger::run_c05(seed, plan);
        }
        #[cfg(feature = "durable")]
        if seed.case == CampaignCase::IncompatiblePersistedStateAndMissedWake {
            return quarantine::run_c06(seed, plan);
        }
        let cluster = LiveCluster::boot(seed, PeerApps::Counter);
        match seed.case {
            CampaignCase::RevocationDuringSaturatedWait => cluster.run_c03(plan),
            CampaignCase::ShutdownDuringPendingRemoteAndDurable => cluster.run_c04(plan),
            CampaignCase::RollingVersionSkew => cluster.run_c08(plan),
            CampaignCase::InvalidIdentityAndAbsentActorFlood => cluster.run_c10(plan),
            other => panic!("live campaign runner does not drive {other:?} yet"),
        }
    }
}

impl CampaignRunner for CampaignLiveRunner {
    fn run(&self, seed: CampaignSeed, plan: &FaultPlan) -> CampaignTranscript {
        Self::run_checked(seed, plan).transcript
    }
}

/// Router cut-set change one live network fault applies.
#[derive(Clone, Copy, Debug)]
enum CutChange {
    Partition(DistinctPair),
    Cut(DirectedLink),
    Heal(DistinctPair),
    HealAll,
}

/// Live mechanism of one planned fault.
#[derive(Clone, Copy, Debug)]
enum LiveMechanism {
    RespawnRouter(CutChange),
    RestartPeer(Peer),
    RestartPair(DistinctPair),
}

fn live_mechanism(fault: Fault) -> LiveMechanism {
    match fault {
        Fault::Partition(pair) => LiveMechanism::RespawnRouter(CutChange::Partition(pair)),
        Fault::Cut(link) => LiveMechanism::RespawnRouter(CutChange::Cut(link)),
        Fault::Heal(pair) => LiveMechanism::RespawnRouter(CutChange::Heal(pair)),
        Fault::HealAll => LiveMechanism::RespawnRouter(CutChange::HealAll),
        Fault::Restart(peer) => LiveMechanism::RestartPeer(peer),
        Fault::SimultaneousRestart(pair) => LiveMechanism::RestartPair(pair),
        Fault::DelayNext { .. } | Fault::DuplicateNext | Fault::LoseNextReceipt(_) => {
            panic!("{fault:?} has no live mechanism")
        }
    }
}

fn spawn_child(role: &CampaignRole, addr: &str, label: String) -> ChildGuard {
    let envs = BTreeMap::from([
        (
            ENV_ROLE,
            serde_json::to_string(role).expect("serialize CampaignRole"),
        ),
        (ENV_ADDR, addr.to_owned()),
        (ENV_CERTS, certs_directory().display().to_string()),
    ]);
    ChildGuard::spawn_test(label, CHILD_TEST_NAME, &envs)
}

/// Next campaign control line from `child`, skipping libtest output.
fn next_line(child: &mut ChildGuard) -> CampaignLine {
    while let Some(line) = child.next_stdout_line() {
        if let Some((_, payload)) = line.split_once(LINE_PREFIX) {
            return serde_json::from_str(payload).expect("valid CampaignLine JSON");
        }
    }
    let diagnostics = child.kill_and_collect_diagnostics();
    panic!("campaign child exited before its next control line\n{diagnostics}");
}

struct LiveRouter {
    child: ChildGuard,
    pid: u32,
    spawned: u32,
}

struct LivePeer {
    child: ChildGuard,
    generation: u8,
    ready: CampaignPeerReady,
}

/// What the caller and host children run: the counter, the C-05 ledgers or the C-06 subjects.
#[derive(Clone, Debug)]
enum PeerApps {
    Counter,
    /// Each ledger lives in a directory that this orchestrator owns, so it outlives a SIGKILL.
    #[cfg(feature = "durable")]
    Ledgers {
        caller: PathBuf,
        host: PathBuf,
    },
    /// Only the host has a store. Each host generation deploys the current `codec`.
    #[cfg(feature = "durable")]
    Subjects {
        host: PathBuf,
        codec: CodecRelease,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HostLifecycle {
    Running,
    ShutDown,
}

struct LiveCluster {
    seed: CampaignSeed,
    apps: PeerApps,
    addr: String,
    router: LiveRouter,
    peers: BTreeMap<Peer, LivePeer>,
    cuts: BTreeSet<DirectedLink>,
    host_lifecycle: HostLifecycle,
    host_schema_version: NonZeroU64,
    generations: Vec<PeerGeneration>,
    identities: Vec<LiveIdentity>,
    schedule: Vec<LiveStep>,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    refusals: Vec<Refusal>,
    /// C-06: the subject and cause of each refusal that a ledger gave itself.
    #[cfg(feature = "durable")]
    quarantined: Vec<RefusedCredit>,
    #[cfg(feature = "durable")]
    stopped: Vec<StoppedCredit>,
    exercised_plan: Vec<ExercisedFault>,
    barrier: u32,
    next_call: u32,
}

impl LiveCluster {
    fn boot(seed: CampaignSeed, apps: PeerApps) -> Self {
        let addr = allocate_unique_localhost_addr();
        let router = Self::spawn_router(&addr, &RouterPolicy::Open, 1);
        let mut cluster = Self {
            seed,
            apps,
            addr,
            router,
            peers: BTreeMap::new(),
            cuts: BTreeSet::new(),
            host_lifecycle: HostLifecycle::Running,
            host_schema_version: SCHEMA_V1,
            generations: Vec::new(),
            identities: Vec::new(),
            schedule: Vec::new(),
            attempts: Vec::new(),
            timeline: Vec::new(),
            refusals: Vec::new(),
            #[cfg(feature = "durable")]
            quarantined: Vec::new(),
            #[cfg(feature = "durable")]
            stopped: Vec::new(),
            exercised_plan: Vec::new(),
            barrier: 0,
            next_call: 0,
        };
        for peer in [Peer::Host, Peer::Caller] {
            let started = cluster.spawn_peer(peer, 1);
            cluster.record_generation(peer, &started);
            cluster.peers.insert(peer, started);
        }
        cluster.await_router_ready();
        if let RouteWarmth::Cold(outcome) = cluster.warm_caller_route(SCHEMA_V1) {
            let diagnostics = cluster
                .peer_mut(Peer::Caller)
                .child
                .kill_and_collect_diagnostics();
            panic!("caller route never warmed at boot: {outcome:?}\n{diagnostics}");
        }
        cluster
    }

    fn spawn_router(addr: &str, policy: &RouterPolicy, spawned: u32) -> LiveRouter {
        let mut child = spawn_child(
            &CampaignRole::Router(policy.clone()),
            addr,
            format!("campaign/router/{spawned}"),
        );
        let CampaignLine::RouterListening { router_pid } = next_line(&mut child) else {
            let diagnostics = child.kill_and_collect_diagnostics();
            panic!("router child must first report RouterListening\n{diagnostics}");
        };
        LiveRouter {
            child,
            pid: router_pid,
            spawned,
        }
    }

    fn spawn_peer(&self, peer: Peer, generation: u8) -> LivePeer {
        let role = match (peer, &self.apps) {
            (Peer::Caller, PeerApps::Counter) => CampaignRole::Caller,
            (Peer::Host, PeerApps::Counter) => CampaignRole::Host(HostLaunch {
                generation,
                initial_schema_version: self.host_schema_version,
            }),
            #[cfg(feature = "durable")]
            (Peer::Caller, PeerApps::Ledgers { caller, .. }) => {
                CampaignRole::LedgerCaller(caller.clone())
            }
            #[cfg(feature = "durable")]
            (Peer::Host, PeerApps::Ledgers { host, .. }) => {
                CampaignRole::LedgerHost(LedgerHostLaunch {
                    generation,
                    store: host.clone(),
                })
            }
            #[cfg(feature = "durable")]
            (Peer::Caller, PeerApps::Subjects { .. }) => CampaignRole::SubjectCaller,
            #[cfg(feature = "durable")]
            (Peer::Host, PeerApps::Subjects { host, codec }) => {
                CampaignRole::SubjectHost(SubjectHostLaunch {
                    ledger: LedgerHostLaunch {
                        generation,
                        store: host.clone(),
                    },
                    codec: *codec,
                })
            }
            (Peer::Standby | Peer::Authority, _) => {
                panic!("{peer:?} lands with the placement campaign steps")
            }
        };
        let mut child = spawn_child(
            &role,
            &self.addr,
            format!("campaign/{peer:?}/gen{generation}"),
        );
        let CampaignLine::PeerReady(ready) = next_line(&mut child) else {
            let diagnostics = child.kill_and_collect_diagnostics();
            panic!("{peer:?} child must first report PeerReady\n{diagnostics}");
        };
        LivePeer {
            child,
            generation,
            ready,
        }
    }

    fn record_generation(&mut self, peer: Peer, started: &LivePeer) -> PeerGeneration {
        let generation = PeerGeneration {
            peer,
            generation: started.generation,
            pid: started.ready.pid,
        };
        self.generations.push(generation);
        self.identities.push(LiveIdentity {
            peer,
            generation: started.generation,
            node_aid: started.ready.node_aid.clone(),
            zids: started.ready.zids.clone(),
        });
        generation
    }

    fn peer(&self, peer: Peer) -> &LivePeer {
        self.peers
            .get(&peer)
            .unwrap_or_else(|| panic!("live peer {peer:?} is running"))
    }

    fn peer_mut(&mut self, peer: Peer) -> &mut LivePeer {
        self.peers
            .get_mut(&peer)
            .unwrap_or_else(|| panic!("live peer {peer:?} is running"))
    }

    fn router_await(&self) -> RouterAwait {
        RouterAwait {
            zids: self
                .peers
                .values()
                .flat_map(|peer| peer.ready.zids.iter().cloned())
                .collect(),
            routes: match self.apps {
                PeerApps::Counter => host_routes(),
                #[cfg(feature = "durable")]
                PeerApps::Ledgers { .. } => ledger_host_routes(),
                #[cfg(feature = "durable")]
                PeerApps::Subjects { .. } => subject_host_routes(),
            },
        }
    }

    /// Deploy `release` with the next host restart.
    #[cfg(feature = "durable")]
    fn deploy_codec(&mut self, release: CodecRelease) {
        let PeerApps::Subjects { codec, .. } = &mut self.apps else {
            panic!("only the C-06 host has a codec release");
        };
        *codec = release;
    }

    fn await_router_ready(&mut self) {
        let request = self.router_await();
        let spawned_pid = self.router.pid;
        let router = &mut self.router.child;
        router.send_command(&LiveRouterCommand::AwaitPeers(request));
        let CampaignLine::RouterReady(ready) = next_line(router) else {
            let diagnostics = router.kill_and_collect_diagnostics();
            panic!("router must answer AwaitPeers with RouterReady\n{diagnostics}");
        };
        assert_eq!(
            ready.router_pid, spawned_pid,
            "RouterReady came from a different router process"
        );
    }

    /// Read the host's counter at `schema_version` until the route answers or the caller's bound runs out.
    fn warm_caller_route(&mut self, schema_version: NonZeroU64) -> RouteWarmth {
        let caller = &mut self.peer_mut(Peer::Caller).child;
        caller.send_command(&LiveCallerCommand::WarmRoute { schema_version });
        match next_line(caller) {
            CampaignLine::RouteWarm => RouteWarmth::Warm,
            CampaignLine::RouteCold(outcome) => RouteWarmth::Cold(outcome),
            other => {
                let diagnostics = caller.kill_and_collect_diagnostics();
                panic!(
                    "caller must answer WarmRoute with RouteWarm or RouteCold, got {other:?}\n{diagnostics}"
                );
            }
        }
    }

    fn record_warm_route(&mut self) {
        let schema_version = self.host_schema_version;
        let warmth = self.warm_caller_route(schema_version);
        self.schedule.push(LiveStep::WarmRoute(warmth));
    }

    /// One router ACL block pair per cut link, matching SIM's directed `SetLink`.
    fn current_policy(&self) -> RouterPolicy {
        if self.cuts.is_empty() {
            return RouterPolicy::Open;
        }
        let mut rules = Vec::with_capacity(self.cuts.len().checked_mul(2).expect("rule count"));
        for link in &self.cuts {
            let from = &self.peer(link.from()).ready;
            let to = &self.peer(link.to()).ready;
            rules.push(AclBlock {
                subject_zids: from.zids.clone(),
                target_node_aid: to.node_aid.clone(),
                direction: AclDirection::DenyIngress,
            });
            rules.push(AclBlock {
                subject_zids: to.zids.clone(),
                target_node_aid: from.node_aid.clone(),
                direction: AclDirection::DenyEgress,
            });
        }
        RouterPolicy::Restricted(RestrictedAcl::new(rules).expect("cut ACL is non-empty"))
    }

    /// SIGKILL the router and respawn it with the policy rendered from the current cut set.
    fn respawn_router_rerender(&mut self) -> RouterRerender {
        let policy = self.current_policy();
        let spawned = self
            .router
            .spawned
            .checked_add(1)
            .expect("router respawns stay below u32::MAX");
        let _killed = self.router.child.kill_and_collect_diagnostics();
        self.router = Self::spawn_router(&self.addr, &policy, spawned);
        self.await_router_ready();
        RouterRerender {
            router_pid: self.router.pid,
            policy,
        }
    }

    fn respawn_router(&mut self) -> FaultEvidence {
        let rerender = self.respawn_router_rerender();
        FaultEvidence::RouterRespawned {
            router_pid: rerender.router_pid,
            policy: rerender.policy,
        }
    }

    fn next_barrier(&mut self) -> Barrier {
        self.barrier = self.barrier.checked_add(1).expect("barrier fits in u32");
        Barrier(self.barrier)
    }

    fn alloc_call(&mut self) -> CallId {
        self.next_call = self.next_call.checked_add(1).expect("call ids fit in u32");
        CallId(self.next_call)
    }

    fn record_host_lines(
        &mut self,
        barrier: Barrier,
        session: u64,
        applied: Vec<super::live_peer::HostApply>,
        refused: Vec<HostObservedRefusal>,
    ) {
        #[cfg(feature = "durable")]
        if matches!(self.apps, PeerApps::Ledgers { .. }) {
            self.schedule.extend(
                applied
                    .iter()
                    .map(|apply| LiveStep::DurableApplied(apply.call)),
            );
        }
        self.timeline
            .extend(applied.into_iter().map(|apply| TimelineEvent {
                barrier,
                kind: TimelineEventKind::EffectApplied(AppliedEffect {
                    call: apply.call,
                    writer: Peer::Host,
                    session,
                    epoch: 0,
                    value: apply.value,
                }),
            }));
        self.refusals
            .extend(refused.into_iter().map(|refusal| Refusal {
                call: refusal.call,
                observer: Peer::Host,
                kind: refusal.kind,
            }));
    }

    /// Send a host command that answers `CampaignLine::Synced`.
    fn send_host_synced(&mut self, command: LiveHostCommand) {
        let host = &mut self.peer_mut(Peer::Host).child;
        host.send_command(&command);
        let line = next_line(host);
        assert_eq!(
            line,
            CampaignLine::Synced,
            "host must answer {command:?} with Synced, got {line:?}"
        );
    }

    /// Open the saturated host counter and record how many held calls applied only then, or that
    /// the hold never took effect.
    fn release_host_gate(&mut self) {
        let host = &mut self.peer_mut(Peer::Host).child;
        host.send_command(&LiveHostCommand::ReleaseGate);
        let step = match next_line(host) {
            CampaignLine::GateReleased { held_applies } => LiveStep::GateReleased { held_applies },
            CampaignLine::GateStalled => LiveStep::GateStalled,
            other => {
                let diagnostics = host.kill_and_collect_diagnostics();
                panic!(
                    "host must answer ReleaseGate with GateReleased or GateStalled, got {other:?}\n{diagnostics}"
                );
            }
        };
        self.schedule.push(step);
    }

    /// Drain every host apply and refusal written before the host answers `Report`.
    fn sync_host(&mut self) {
        if self.host_lifecycle == HostLifecycle::ShutDown {
            return;
        }
        let barrier = Barrier(self.barrier);
        let host = self.peer_mut(Peer::Host);
        let session = u64::from(host.generation);
        host.child.send_command(&LiveHostCommand::Report);
        let mut applied = Vec::new();
        let mut refused = Vec::new();
        #[cfg(feature = "durable")]
        let mut quarantined = Vec::new();
        #[cfg(feature = "durable")]
        let mut stopped = Vec::new();
        loop {
            match next_line(&mut host.child) {
                CampaignLine::Applied(apply) => applied.push(apply),
                CampaignLine::Refused(refusal) => refused.push(refusal),
                #[cfg(feature = "durable")]
                CampaignLine::Quarantined(credit) => {
                    refused.push(HostObservedRefusal {
                        call: credit.call,
                        kind: HostRefusal::Quarantined,
                    });
                    quarantined.push(RefusedCredit {
                        barrier,
                        call: credit.call,
                        subject: credit.subject,
                        cause: credit.cause,
                    });
                }
                #[cfg(feature = "durable")]
                CampaignLine::CreditStopped(credit) => stopped.push(credit),
                CampaignLine::Synced => break,
                other => {
                    let diagnostics = host.child.kill_and_collect_diagnostics();
                    panic!("unexpected host line while syncing: {other:?}\n{diagnostics}");
                }
            }
        }
        #[cfg(feature = "durable")]
        self.quarantined.extend(quarantined);
        #[cfg(feature = "durable")]
        self.stopped.extend(stopped);
        self.record_host_lines(barrier, session, applied, refused);
    }

    /// Saturate the reachable host with calls it can never read, then stop it gracefully and
    /// record its final applies, refusals and [`LiveStep::HostShutdown`].
    fn shut_down_saturated_host(&mut self, base_step: u8) {
        self.record_warm_route();
        self.saturate_burst(SaturateMode::StopAfterFirst, base_step);
        let barrier = Barrier(self.barrier);
        let host = self.peer_mut(Peer::Host);
        let session = u64::from(host.generation);
        host.child.send_command(&LiveHostCommand::Shutdown);
        let mut applied = Vec::new();
        let mut refused = Vec::new();
        let shutdown = loop {
            match next_line(&mut host.child) {
                CampaignLine::Applied(apply) => applied.push(apply),
                CampaignLine::Refused(refusal) => refused.push(refusal),
                CampaignLine::ShutdownComplete(shutdown) => break shutdown,
                other => {
                    let diagnostics = host.child.kill_and_collect_diagnostics();
                    panic!("unexpected host line during shutdown: {other:?}\n{diagnostics}");
                }
            }
        };
        self.record_host_lines(barrier, session, applied, refused);
        self.schedule.push(LiveStep::HostShutdown(shutdown));
        self.host_lifecycle = HostLifecycle::ShutDown;
    }

    fn call_with_schema(
        &mut self,
        origin: AttemptOrigin,
        delta: u64,
        schema_version: NonZeroU64,
        budget: CallBudget,
    ) -> Attempt {
        let call = self.alloc_call();
        let method = CampaignMethod::Increment(delta);
        let live = LiveCall {
            call,
            method,
            origin,
            budget,
            schema_version,
        };
        self.schedule.push(LiveStep::Call(call));
        let caller = &mut self.peer_mut(Peer::Caller).child;
        caller.send_command(&LiveCallerCommand::Call(live));
        let CampaignLine::Settled(settled) = next_line(caller) else {
            let diagnostics = caller.kill_and_collect_diagnostics();
            panic!("caller must answer Call with Settled\n{diagnostics}");
        };
        assert_eq!(settled.call, call, "caller settled a different call");
        self.sync_host();
        Attempt {
            call,
            target: Peer::Host,
            expected_epoch: ExpectedEpochSpec::Any,
            method,
            origin,
            outcome: settled.outcome,
        }
    }

    fn call(&mut self, origin: AttemptOrigin, delta: u64, budget: CallBudget) -> Attempt {
        let schema_version = self.host_schema_version;
        self.call_with_schema(origin, delta, schema_version, budget)
    }

    fn record_call(&mut self, origin: AttemptOrigin, delta: u64) {
        let attempt = self.call(origin, delta, CallBudget::Campaign);
        self.attempts.push(attempt);
    }

    fn record_call_with_schema(
        &mut self,
        origin: AttemptOrigin,
        delta: u64,
        schema_version: NonZeroU64,
    ) -> Attempt {
        let attempt = self.call_with_schema(origin, delta, schema_version, CallBudget::Campaign);
        self.attempts.push(attempt);
        attempt
    }

    /// Prefill the host gate and send 4 concurrent increments to saturate the 2-slot mailbox
    /// (1 active + 2 queued + 1 `HostRefusal::Saturated` overflow).
    fn saturate_burst(&mut self, mode: SaturateMode, base_step: u8) {
        self.next_barrier();
        self.send_host_synced(LiveHostCommand::SaturateMailbox(mode));
        let schema_version = self.host_schema_version;
        let mut calls = Vec::with_capacity(4);
        for offset in 0_u8..4 {
            let call = self.alloc_call();
            let delta = step_delta(self.seed, base_step.wrapping_add(offset));
            self.schedule.push(LiveStep::Call(call));
            calls.push(LiveCall {
                call,
                method: CampaignMethod::Increment(delta),
                origin: AttemptOrigin::Authorized,
                budget: CallBudget::Campaign,
                schema_version,
            });
        }
        let caller = &mut self.peer_mut(Peer::Caller).child;
        caller.send_command(&LiveCallerCommand::CallBatch(calls.clone()));
        let CampaignLine::BatchSettled(settlements) = next_line(caller) else {
            let diagnostics = caller.kill_and_collect_diagnostics();
            panic!("caller must answer CallBatch with BatchSettled\n{diagnostics}");
        };
        assert_eq!(
            settlements.len(),
            calls.len(),
            "batch settled wrong number of calls"
        );
        self.sync_host();
        for (live, settled) in calls.into_iter().zip(settlements) {
            assert_eq!(settled.call, live.call, "batch settled a different call");
            self.attempts.push(Attempt {
                call: live.call,
                target: Peer::Host,
                expected_epoch: ExpectedEpochSpec::Any,
                method: live.method,
                origin: live.origin,
                outcome: settled.outcome,
            });
        }
    }

    /// An absent protocol is refused pre-send only from a cached host advertisement. Every
    /// forged call ends `NoReply`, which invalidates the caller's cached route, and
    /// rediscovering it is a caller-host round trip, so it needs both directions open;
    /// SIM's probe always holds one cached.
    fn host_rediscoverable(&self) -> bool {
        let pair = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct peers");
        directed_links(pair)
            .iter()
            .all(|link| !self.cuts.contains(link))
    }

    fn flood_burst(&mut self, delta: u64) {
        self.next_barrier();
        self.record_call(AttemptOrigin::ForgedIdentity, delta);
        if self.host_rediscoverable() {
            self.record_call(AttemptOrigin::AbsentActor, delta);
        }
        self.record_call(AttemptOrigin::Authorized, delta);
    }

    fn apply_cut_change(&mut self, change: CutChange) {
        match change {
            CutChange::Partition(pair) => {
                self.cuts.extend(directed_links(pair));
            }
            CutChange::Cut(link) => {
                self.cuts.insert(link);
            }
            CutChange::Heal(pair) => {
                for link in directed_links(pair) {
                    self.cuts.remove(&link);
                }
            }
            CutChange::HealAll => self.cuts.clear(),
        }
    }

    fn restart_peer(&mut self, peer: Peer) -> FaultEvidence {
        self.sync_host();
        let next_generation = self
            .peer(peer)
            .generation
            .checked_add(1)
            .expect("peer generations stay below u8::MAX");
        let previous = self
            .peers
            .remove(&peer)
            .unwrap_or_else(|| panic!("live peer {peer:?} is running"));
        drop(previous);
        let started = self.spawn_peer(peer, next_generation);
        let generation = self.record_generation(peer, &started);
        self.peers.insert(peer, started);
        if peer == Peer::Host {
            self.host_lifecycle = HostLifecycle::Running;
        }
        let router_rerender = if self.cuts.is_empty() {
            self.await_router_ready();
            None
        } else {
            Some(self.respawn_router_rerender())
        };
        FaultEvidence::PeerRestarted {
            generation,
            router_rerender,
        }
    }

    fn restart_pair(&mut self, pair: DistinctPair) -> FaultEvidence {
        self.sync_host();
        let first_peer = pair.left();
        let second_peer = pair.right();
        let first_next = self
            .peer(first_peer)
            .generation
            .checked_add(1)
            .expect("peer generations stay below u8::MAX");
        let second_next = self
            .peer(second_peer)
            .generation
            .checked_add(1)
            .expect("peer generations stay below u8::MAX");
        // Drop both old processes before spawning either replacement so the outage overlaps.
        let first_old = self
            .peers
            .remove(&first_peer)
            .unwrap_or_else(|| panic!("live peer {first_peer:?} is running"));
        let second_old = self
            .peers
            .remove(&second_peer)
            .unwrap_or_else(|| panic!("live peer {second_peer:?} is running"));
        drop(first_old);
        drop(second_old);
        let first_started = self.spawn_peer(first_peer, first_next);
        let second_started = self.spawn_peer(second_peer, second_next);
        let first_gen = self.record_generation(first_peer, &first_started);
        let second_gen = self.record_generation(second_peer, &second_started);
        self.peers.insert(first_peer, first_started);
        self.peers.insert(second_peer, second_started);
        if first_peer == Peer::Host || second_peer == Peer::Host {
            self.host_lifecycle = HostLifecycle::Running;
        }
        let router_rerender = if self.cuts.is_empty() {
            self.await_router_ready();
            None
        } else {
            Some(self.respawn_router_rerender())
        };
        FaultEvidence::PairRestarted {
            generations: [first_gen, second_gen],
            router_rerender,
        }
    }

    fn execute_fault(&mut self, placed: PlacedFault) {
        self.next_barrier();
        let evidence = match live_mechanism(placed.fault) {
            LiveMechanism::RespawnRouter(change) => {
                self.apply_cut_change(change);
                self.respawn_router()
            }
            LiveMechanism::RestartPeer(peer) => self.restart_peer(peer),
            LiveMechanism::RestartPair(pair) => self.restart_pair(pair),
        };
        self.schedule.push(LiveStep::Fault(placed));
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
    }

    fn finish_transcript(
        self,
        sim_only_skipped: Vec<PlacedFault>,
        recovery_probe: Attempt,
    ) -> CampaignRunOutcome {
        CampaignRunOutcome {
            transcript: CampaignTranscript {
                seed: self.seed,
                substrate: Substrate::SeparateOsBinaries(OsIsolation {
                    orchestrator_pid: std::process::id(),
                    generations: self.generations,
                    identities: self.identities,
                    schedule: self.schedule,
                }),
                attempts: self.attempts,
                timeline: self.timeline,
                refusals: self.refusals,
                durable_after_recovery: Vec::new(),
                wakes: Vec::new(),
                exercised_plan: self.exercised_plan,
                sim_only_skipped,
                recovery_probe,
            },
            scenario_check: Ok(()),
        }
    }

    fn record_schema_probe(&mut self, delta: u64, requested: NonZeroU64, advertised: NonZeroU64) {
        let attempt = self.record_call_with_schema(AttemptOrigin::Authorized, delta, requested);
        self.schedule.push(LiveStep::SchemaProbe(SchemaProbe {
            call: attempt.call,
            requested,
            advertised,
        }));
    }

    /// Advertise [`SCHEMA_V2`] once, recording the push.
    fn push_schema_v2(&mut self) {
        self.host_schema_version = SCHEMA_V2;
        self.send_host_synced(LiveHostCommand::SetSchemaVersion(SCHEMA_V2));
        self.schedule.push(LiveStep::SchemaPush);
    }

    /// Wait over open links until the caller's route answers at the pushed [`SCHEMA_V2`].
    ///
    /// A discovery push is `CongestionControl::Drop` and can outrun the caller's subscription on
    /// a respawned router, so a push that does not arrive is repeated a bounded number of times.
    /// A route that still refuses is recorded cold.
    fn converge_on_schema_v2(&mut self) {
        let stale = RouteWarmth::Cold(CallerOutcome::RefusedPreSend(PreSendRefusal::Incompatible));
        let mut warmth = self.warm_caller_route(SCHEMA_V2);
        for _ in 0..SCHEMA_PUSH_REPEATS {
            if warmth != stale {
                break;
            }
            eprintln!(
                "campaign live c08 seed {:#x} repeats a lost discovery push",
                self.seed.value
            );
            self.push_schema_v2();
            warmth = self.warm_caller_route(SCHEMA_V2);
        }
        self.schedule.push(LiveStep::WarmRoute(warmth));
    }

    fn run_c03(mut self, plan: &FaultPlan) -> CampaignRunOutcome {
        let live = for_live(plan);
        let mut pending = live.faults.iter().copied().peekable();

        self.saturate_burst(SaturateMode::StayRunning, 1);
        self.send_host_synced(LiveHostCommand::Revoke);
        self.next_barrier();
        let revoked = self.call(
            AttemptOrigin::Authorized,
            step_delta(self.seed, 5),
            CallBudget::Campaign,
        );
        self.schedule
            .push(LiveStep::RevokedUnderSaturation(revoked.call));
        self.attempts.push(revoked);

        if let Some(placed) = pending.next_if(|placed| {
            placed.at == SkeletonStep(0)
                && matches!(placed.fault, Fault::Partition(_) | Fault::Cut(_))
        }) {
            self.execute_fault(placed);
        }

        self.release_host_gate();
        self.send_host_synced(LiveHostCommand::RestoreGrant);
        self.sync_host();

        let mid_revoke_step = u8::try_from(1 + (self.seed.value % 5)).expect("1..=5 fits in u8");
        for step in 0..HEAL_ALL_STEP.0 {
            while let Some(placed) = pending.next_if(|placed| placed.at == SkeletonStep(step)) {
                self.execute_fault(placed);
            }
            self.record_call(
                AttemptOrigin::Authorized,
                step_delta(self.seed, step.wrapping_add(3)),
            );
            if step == mid_revoke_step && self.host_rediscoverable() {
                self.send_host_synced(LiveHostCommand::Revoke);
                self.record_call(AttemptOrigin::Authorized, 1);
                self.send_host_synced(LiveHostCommand::RestoreGrant);
            }
        }
        for placed in pending {
            self.execute_fault(placed);
        }

        self.record_warm_route();
        self.next_barrier();
        let probe_delta = 1 + (self.seed.value % 7);
        let recovery_probe =
            self.call(AttemptOrigin::Authorized, probe_delta, CallBudget::Recovery);

        self.finish_transcript(live.sim_only, recovery_probe)
    }

    fn run_c04(mut self, plan: &FaultPlan) -> CampaignRunOutcome {
        let live = for_live(plan);
        let mut pending = live.faults.iter().copied().peekable();
        let mut shutdown = SaturatedShutdown::Pending;

        self.saturate_burst(SaturateMode::StayRunning, 1);
        self.release_host_gate();
        self.sync_host();

        for step in 0..HEAL_ALL_STEP.0 {
            while let Some(placed) = pending.next_if(|placed| placed.at == SkeletonStep(step)) {
                if shutdown == SaturatedShutdown::Pending
                    && placed.fault.crashes_host()
                    && self.host_rediscoverable()
                {
                    self.shut_down_saturated_host(step.wrapping_add(5));
                    shutdown = SaturatedShutdown::Done;
                }
                self.execute_fault(placed);
            }
            self.record_call(
                AttemptOrigin::Authorized,
                step_delta(self.seed, step.wrapping_add(2)),
            );
        }
        for placed in pending {
            self.execute_fault(placed);
        }

        self.record_warm_route();
        self.next_barrier();
        let probe_delta = 1 + (self.seed.value % 7);
        let recovery_probe =
            self.call(AttemptOrigin::Authorized, probe_delta, CallBudget::Recovery);

        self.finish_transcript(live.sim_only, recovery_probe)
    }

    fn run_c08(mut self, plan: &FaultPlan) -> CampaignRunOutcome {
        let live = for_live(plan);
        let mut pending = live.faults.iter().copied().peekable();
        let roll_schema_step = u8::try_from(1 + (self.seed.value % 4)).expect("1..=4 fits in u8");

        // Pre-roll probes execute while connected after boot so every seed verifies
        // requested > advertised (v2 against v1) before any step-0 cut.
        self.next_barrier();
        self.record_schema_probe(1, SCHEMA_V2, SCHEMA_V1);
        self.record_schema_probe(1, SCHEMA_V1, SCHEMA_V1);

        for step in 0..HEAL_ALL_STEP.0 {
            if step == roll_schema_step {
                self.push_schema_v2();
            }
            while let Some(placed) = pending.next_if(|placed| placed.at == SkeletonStep(step)) {
                self.execute_fault(placed);
            }
            let delta = step_delta(self.seed, step.wrapping_add(2));
            let rediscoverable = self.host_rediscoverable();
            if step == roll_schema_step && rediscoverable {
                self.converge_on_schema_v2();
                self.record_schema_probe(delta, SCHEMA_V1, SCHEMA_V2);
                self.record_schema_probe(delta, SCHEMA_V2, SCHEMA_V2);
            } else {
                let current = self.host_schema_version;
                let _probe =
                    self.record_call_with_schema(AttemptOrigin::Authorized, delta, current);
            }
        }
        for placed in pending {
            self.execute_fault(placed);
        }

        self.push_schema_v2();
        self.converge_on_schema_v2();
        self.next_barrier();
        self.record_schema_probe(1, SCHEMA_V1, SCHEMA_V2);
        self.record_schema_probe(1, SCHEMA_V2, SCHEMA_V2);
        self.next_barrier();
        let probe_delta = 1 + (self.seed.value % 7);
        let recovery_probe = self.call_with_schema(
            AttemptOrigin::Authorized,
            probe_delta,
            SCHEMA_V2,
            CallBudget::Recovery,
        );

        self.finish_transcript(live.sim_only, recovery_probe)
    }

    fn run_c10(mut self, plan: &FaultPlan) -> CampaignRunOutcome {
        let live = for_live(plan);
        let mut pending = live.faults.iter().copied().peekable();
        for step in 0..HEAL_ALL_STEP.0 {
            while let Some(placed) = pending.next_if(|placed| placed.at == SkeletonStep(step)) {
                self.execute_fault(placed);
            }
            self.flood_burst(step_delta(self.seed, step.wrapping_add(2)));
        }
        for placed in pending {
            self.execute_fault(placed);
        }

        self.record_warm_route();
        self.next_barrier();
        self.record_call(AttemptOrigin::ForgedIdentity, 1);
        self.record_call(AttemptOrigin::AbsentActor, 1);
        self.record_warm_route();
        self.next_barrier();
        let probe_delta = 1 + (self.seed.value % 7);
        let recovery_probe =
            self.call(AttemptOrigin::Authorized, probe_delta, CallBudget::Recovery);

        self.finish_transcript(live.sim_only, recovery_probe)
    }
}

/// Whether C-04 has stopped its saturated host yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SaturatedShutdown {
    Pending,
    Done,
}

fn directed_links(pair: DistinctPair) -> [DirectedLink; 2] {
    [
        DirectedLink::new(pair.left(), pair.right()).expect("distinct pair"),
        DirectedLink::new(pair.right(), pair.left()).expect("distinct pair"),
    ]
}

/// The host pushes its new schema while the caller is cut off, so that push is always lost. The
/// caller keeps its cached advertisement, and only a repeated push brings it the new version.
#[test]
fn a_schema_push_lost_in_a_cut_is_repeated_and_recorded() {
    let mut cluster = LiveCluster::boot(
        CampaignSeed {
            value: DEFAULT_CAMPAIGN_SEED,
            case: CampaignCase::RollingVersionSkew,
        },
        PeerApps::Counter,
    );
    let pair = DistinctPair::new(Peer::Caller, Peer::Host).expect("distinct peers");
    cluster.apply_cut_change(CutChange::Partition(pair));
    cluster.respawn_router();
    cluster.push_schema_v2();
    cluster.apply_cut_change(CutChange::HealAll);
    cluster.respawn_router();

    cluster.converge_on_schema_v2();

    let pushes = cluster
        .schedule
        .iter()
        .take_while(|step| **step == LiveStep::SchemaPush)
        .count();
    // A loaded host can need the second allowed repeat too.
    assert!(
        (2..=1 + usize::from(SCHEMA_PUSH_REPEATS)).contains(&pushes),
        "the lost push must be repeated: {:?}",
        cluster.schedule
    );
    assert_eq!(
        cluster.schedule[pushes..],
        [LiveStep::WarmRoute(RouteWarmth::Warm)]
    );
}

/// No call reaches the held counter, so the host must report the stall and still open its gate.
/// Three later calls prove that: a gate that stayed closed holds only two of their tokens.
#[test]
fn a_hold_that_no_call_reaches_is_recorded_as_stalled() {
    let mut cluster = LiveCluster::boot(
        CampaignSeed {
            value: DEFAULT_CAMPAIGN_SEED,
            case: CampaignCase::RevocationDuringSaturatedWait,
        },
        PeerApps::Counter,
    );
    cluster.send_host_synced(LiveHostCommand::SaturateMailbox(SaturateMode::StayRunning));

    cluster.release_host_gate();

    assert_eq!(cluster.schedule, [LiveStep::GateStalled]);
    let outcomes = [(); 3].map(|()| {
        cluster
            .call(AttemptOrigin::Authorized, 1, CallBudget::Recovery)
            .outcome
    });
    assert_eq!(outcomes, [1, 2, 3].map(CallerOutcome::Completed));
}
