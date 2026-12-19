//! Separate-OS-binary mutual-TLS Zenoh campaign orchestrator (`#486` Decision 6).
//!
//! Every peer is a client of one router child. Partitions and directed cuts SIGKILL the
//! router and respawn it with the [`RouterPolicy`] rendered from the current cut set (real
//! TCP link drop and reconnect), restarts SIGKILL and respawn the peer and re-render the
//! router ACL for its fresh `ZenohId`, and no command is released before `RouterReady`.

use std::collections::{BTreeMap, BTreeSet};

use super::super::network_support::certificates::directory as certs_directory;
use super::super::zenoh_runner::{ChildGuard, allocate_unique_localhost_addr};
use super::fault::{
    AclBlock, AclDirection, DirectedLink, DistinctPair, Fault, FaultPlan, HEAL_ALL_STEP, Peer,
    PlacedFault, RestrictedAcl, RouterPolicy, SkeletonStep, for_live,
};
use super::law::{
    AppliedEffect, Attempt, AttemptOrigin, Barrier, CallId, CallerOutcome, CampaignLaw,
    CampaignMethod, CampaignTranscript, ExercisedFault, ExpectedEpochSpec, FaultEvidence,
    LawViolation, Refusal, TimelineEvent, TimelineEventKind,
};
use super::live_peer::{
    CallBudget, CampaignLine, CampaignPeerReady, CampaignRole, ENV_ADDR, ENV_CERTS, ENV_ROLE,
    LINE_PREFIX, LiveCall, LiveCallerCommand, LiveHostCommand, LiveRouterCommand, RouterAwait,
    host_routes,
};
use super::sim_runner::step_delta;
use super::{
    CampaignCase, CampaignRunOutcome, CampaignRunner, CampaignSeed, LiveIdentity, LiveStep,
    OsIsolation, PeerGeneration, Substrate,
};

const CHILD_TEST_NAME: &str = "remote_adapter::parity::campaign::campaign_live_peer";

/// Live cases this runner drives; the rest land with Steps 2b-5.
#[must_use]
pub(super) const fn supports_case(case: CampaignCase) -> bool {
    matches!(case, CampaignCase::InvalidIdentityAndAbsentActorFlood)
}

/// Separate-OS-binary mTLS Zenoh implementation of [`CampaignRunner`].
pub(super) struct CampaignLiveRunner;

impl CampaignLiveRunner {
    /// Run `plan` over separate OS binaries; a caller route that stays cold after `HealAll`
    /// is a `RecoversAfterHeal` violation, reported with the transcript so it replays.
    pub(super) fn run_checked(seed: CampaignSeed, plan: &FaultPlan) -> CampaignRunOutcome {
        assert!(
            supports_case(seed.case),
            "live campaign runner does not drive {:?} yet",
            seed.case
        );
        LiveCluster::boot(seed).run_c10(plan)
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

/// Live C-10 mechanism of one planned fault.
#[derive(Clone, Copy, Debug)]
enum LiveMechanism {
    RespawnRouter(CutChange),
    RestartPeer(Peer),
}

fn live_mechanism(fault: Fault) -> LiveMechanism {
    match fault {
        Fault::Partition(pair) => LiveMechanism::RespawnRouter(CutChange::Partition(pair)),
        Fault::Cut(link) => LiveMechanism::RespawnRouter(CutChange::Cut(link)),
        Fault::Heal(pair) => LiveMechanism::RespawnRouter(CutChange::Heal(pair)),
        Fault::HealAll => LiveMechanism::RespawnRouter(CutChange::HealAll),
        Fault::Restart(peer) => LiveMechanism::RestartPeer(peer),
        Fault::SimultaneousRestart(_)
        | Fault::DelayNext { .. }
        | Fault::DuplicateNext
        | Fault::LoseNextReceipt(_) => {
            panic!("{fault:?} has no live C-10 mechanism in Step 2a")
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

struct LiveCluster {
    seed: CampaignSeed,
    addr: String,
    router: LiveRouter,
    peers: BTreeMap<Peer, LivePeer>,
    cuts: BTreeSet<DirectedLink>,
    generations: Vec<PeerGeneration>,
    identities: Vec<LiveIdentity>,
    schedule: Vec<LiveStep>,
    attempts: Vec<Attempt>,
    timeline: Vec<TimelineEvent>,
    refusals: Vec<Refusal>,
    exercised_plan: Vec<ExercisedFault>,
    barrier: u32,
    next_call: u32,
}

impl LiveCluster {
    fn boot(seed: CampaignSeed) -> Self {
        let addr = allocate_unique_localhost_addr();
        let router = Self::spawn_router(&addr, &RouterPolicy::Open, 1);
        let mut cluster = Self {
            seed,
            addr,
            router,
            peers: BTreeMap::new(),
            cuts: BTreeSet::new(),
            generations: Vec::new(),
            identities: Vec::new(),
            schedule: Vec::new(),
            attempts: Vec::new(),
            timeline: Vec::new(),
            refusals: Vec::new(),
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
        if let Err(outcome) = cluster.warm_caller_route() {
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
        let role = match peer {
            Peer::Caller => CampaignRole::Caller,
            Peer::Host => CampaignRole::Host,
            Peer::Standby | Peer::Authority => {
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
            routes: host_routes(),
        }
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

    /// Read the host's counter until the route answers; `Err` carries the last read's outcome.
    fn warm_caller_route(&mut self) -> Result<(), CallerOutcome> {
        let caller = &mut self.peer_mut(Peer::Caller).child;
        caller.send_command(&LiveCallerCommand::WarmRoute);
        match next_line(caller) {
            CampaignLine::RouteWarm => Ok(()),
            CampaignLine::RouteCold(outcome) => Err(outcome),
            other => {
                let diagnostics = caller.kill_and_collect_diagnostics();
                panic!(
                    "caller must answer WarmRoute with RouteWarm or RouteCold, got {other:?}\n{diagnostics}"
                );
            }
        }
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
    fn respawn_router(&mut self) -> FaultEvidence {
        let policy = self.current_policy();
        let spawned = self
            .router
            .spawned
            .checked_add(1)
            .expect("router respawns stay below u32::MAX");
        let _killed = self.router.child.kill_and_collect_diagnostics();
        self.router = Self::spawn_router(&self.addr, &policy, spawned);
        self.await_router_ready();
        FaultEvidence::RouterRespawned {
            router_pid: self.router.pid,
            policy,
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

    /// Drain every host apply and refusal written before the host answers `Report`.
    fn sync_host(&mut self) {
        let barrier = Barrier(self.barrier);
        let host = self.peer_mut(Peer::Host);
        let session = u64::from(host.generation);
        host.child.send_command(&LiveHostCommand::Report);
        let mut applied = Vec::new();
        let mut refused = Vec::new();
        loop {
            match next_line(&mut host.child) {
                CampaignLine::Applied(apply) => applied.push(apply),
                CampaignLine::Refused(refusal) => refused.push(refusal),
                CampaignLine::Synced => break,
                other => {
                    let diagnostics = host.child.kill_and_collect_diagnostics();
                    panic!("unexpected host line while syncing: {other:?}\n{diagnostics}");
                }
            }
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

    fn call(&mut self, origin: AttemptOrigin, delta: u64, budget: CallBudget) -> Attempt {
        let call = self.alloc_call();
        let method = CampaignMethod::Increment(delta);
        let live = LiveCall {
            call,
            method,
            origin,
            budget,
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

    fn record_call(&mut self, origin: AttemptOrigin, delta: u64) {
        let attempt = self.call(origin, delta, CallBudget::Campaign);
        self.attempts.push(attempt);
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
        if self.cuts.is_empty() {
            self.await_router_ready();
        } else {
            let _rerendered = self.respawn_router();
        }
        FaultEvidence::PeerRestarted(generation)
    }

    fn execute_fault(&mut self, placed: PlacedFault) {
        self.next_barrier();
        let evidence = match live_mechanism(placed.fault) {
            LiveMechanism::RespawnRouter(change) => {
                self.apply_cut_change(change);
                self.respawn_router()
            }
            LiveMechanism::RestartPeer(peer) => self.restart_peer(peer),
        };
        self.schedule.push(LiveStep::Fault(placed));
        self.exercised_plan.push(ExercisedFault {
            planned: placed,
            evidence,
        });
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

        let healed = self.warm_caller_route();
        self.next_barrier();
        self.record_call(AttemptOrigin::ForgedIdentity, 1);
        self.record_call(AttemptOrigin::AbsentActor, 1);
        let rewarmed = self.warm_caller_route();
        self.next_barrier();
        let probe_delta = 1 + (self.seed.value % 7);
        let recovery_probe =
            self.call(AttemptOrigin::Authorized, probe_delta, CallBudget::Recovery);
        let seed = self.seed;
        let scenario_check = healed.and(rewarmed).map_err(|outcome| LawViolation {
            law: CampaignLaw::RecoversAfterHeal,
            seed,
            detail: format!(
                "caller route stayed cold after HealAll: warm-up read settled {outcome:?}"
            ),
        });

        let transcript = CampaignTranscript {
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
            sim_only_skipped: live.sim_only,
            recovery_probe,
        };
        CampaignRunOutcome {
            transcript,
            scenario_check,
        }
    }
}

fn directed_links(pair: DistinctPair) -> [DirectedLink; 2] {
    [
        DirectedLink::new(pair.left(), pair.right()).expect("distinct pair"),
        DirectedLink::new(pair.right(), pair.left()).expect("distinct pair"),
    ]
}
