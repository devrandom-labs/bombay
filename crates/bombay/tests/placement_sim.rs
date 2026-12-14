//! Layer 2b deterministic multi-host `ClusterSimulator` witnesses for `PLACE1`
//! (`PLACE-02`, `03`, `05`, `06`, `07`, `10`, `11`).
//!
//! Compiles unconditionally (`--no-default-features` and `--all-features`) with
//! zero live sockets, zero wall-clock sleeps, and zero external adapters.

use core::convert::Infallible;
use core::num::{NonZeroU64, NonZeroUsize};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bombay::ports::identity::{
    ActorName, AdvertisedProtocol, AdvertisementEndpoint, AdvertisementLimits,
    AdvertisementRouteInput, AdvertisementVersion, CompatibilityRequirement, DiscoveryEpoch,
    ForwardingSupport, NodeAdvertisement, NodeAdvertisementInput, PrincipalAid, RouteCache,
    RouteCacheConfig, RouteResolution, RouteTime, RouteUpdateOutcome,
};
use bombay::ports::placement::{
    ActiveGrantTable, Affinity, AuthorityTime, DeploymentId, Durability, FamilyPolicy,
    GrantAcquisition, GrantAcquisitionMode, GrantRenewal, Holder, InMemoryPlacementAuthority,
    MemberEligibility, MembershipRefusal, OwnedCandidate, OwnedPlacementPolicy,
    OwnedPlacementRefusal, OwnershipEpoch, PlacementAdmissionRefusal, PlacementAuthorityPort,
    PlacementClaim, PlacementEpochFence, PlacementMode, PlacementPortError, PlacementScope,
    PlacementStormConfig, PlacementStormLimiter, ProtocolName, ReconcileOutcome, ReplicationMode,
    Resources, ScopedActorId, StaticMembership, TenantId,
};
use bombay::ports::transport::{Datagram, Endpoint, Handoff, TransportPort};
use bombay::testing::{
    ClusterSimulator, DropReason, HostId, HostInput, HostStep, LinkState, PacketAction, PacketId,
    ScenarioEvent, ScenarioInput, SimHost,
};

const HOST_0: HostId = HostId::new(0);
const HOST_1: HostId = HostId::new(1);
const HOST_2: HostId = HostId::new(2);
const CONTROLLER_AID: &str = "DGNvbnRyb2xsZXIAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn nz64(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive constant")
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).expect("positive constant")
}

fn sim_deployment() -> DeploymentId {
    DeploymentId::try_from(Box::<str>::from("sim-placement-dep")).expect("deployment")
}

fn sim_tenant() -> TenantId {
    TenantId::try_from(Box::<str>::from("sim-placement-tenant")).expect("tenant")
}

fn sim_protocol() -> ProtocolName {
    ProtocolName::try_from(Box::<str>::from("account")).expect("protocol")
}

fn sim_scope(name: &str) -> PlacementScope {
    PlacementScope {
        deployment: sim_deployment(),
        tenant: sim_tenant(),
        actor: ScopedActorId {
            controller: CONTROLLER_AID.parse::<PrincipalAid>().expect("controller"),
            name: ActorName::try_from(Box::<str>::from(name)).expect("actor"),
        },
    }
}

fn sim_acquisition(
    scope: PlacementScope,
    holder: Holder,
    lease_term: u64,
    mode: GrantAcquisitionMode,
) -> GrantAcquisition {
    let protocol = sim_protocol();
    let resources = Resources {
        cpu_millis: 10,
        memory_bytes: 512,
    };
    GrantAcquisition {
        scope,
        mode,
        policy: OwnedPlacementPolicy {
            mode: PlacementMode::Automatic,
            family: FamilyPolicy {
                protocol: protocol.clone(),
                durability: Durability::Durable,
                resources,
                lease_term: nz64(lease_term),
                replication: ReplicationMode::SingleWriter,
            },
            affinity: Affinity::default(),
        },
        candidate: OwnedCandidate {
            holder,
            protocols: BTreeSet::from([protocol]),
            durability: Durability::Durable,
            available: resources,
            occupants: BTreeMap::new(),
        },
    }
}

fn block_ready<F: core::future::Future>(future: F) -> F::Output {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let pinned = pin!(future);
    match pinned.poll(&mut cx) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("in-memory placement future unexpectedly yielded Pending"),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SimAcquireFault {
    Normal,
    UncertainBeforeCommit,
    UncertainAfterCommit,
}

#[derive(Debug, thiserror::Error)]
#[error("injected simulated uncertainty")]
struct SimUncertainError;

#[derive(Clone, Debug)]
enum SimCommand {
    Activate {
        scope: PlacementScope,
        lease_term: u64,
        mode: Box<GrantAcquisitionMode>,
    },
    Reconcile {
        scope: PlacementScope,
    },
    SendCommand {
        to: Endpoint,
        scope_name: String,
        expected_epoch: OwnershipEpoch,
    },
    AttemptUncertainActivate {
        scope: PlacementScope,
        fault: SimAcquireFault,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SimObservation {
    Activated {
        scope: PlacementScope,
        epoch: OwnershipEpoch,
    },
    ActivationDenied {
        scope: PlacementScope,
        reason: DenialKind,
    },
    Reconciled {
        scope: PlacementScope,
        outcome: ReconcileOutcome,
    },
    CommandSent {
        enqueued: bool,
    },
    InboundAdmitted {
        scope: PlacementScope,
        epoch: OwnershipEpoch,
    },
    InboundRefused {
        scope: PlacementScope,
        refusal: PlacementAdmissionRefusal,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DenialKind {
    Storm,
    Membership,
    Held,
    Uncertain,
    Other,
}

#[derive(Clone)]
struct SimHostConfig {
    authority: Arc<InMemoryPlacementAuthority<StaticMembership>>,
    storm_config: PlacementStormConfig,
}

struct PlacedSimHost {
    holder: Holder,
    authority: Arc<InMemoryPlacementAuthority<StaticMembership>>,
    grants: ActiveGrantTable,
    storm: PlacementStormLimiter,
    hydrated_scopes: BTreeSet<PlacementScope>,
}

impl SimHost for PlacedSimHost {
    type Config = SimHostConfig;
    type Input = SimCommand;
    type Observation = SimObservation;
    type StartupError = Infallible;

    fn boot(
        config: &Self::Config,
        endpoint: &Endpoint,
        _now: Duration,
    ) -> Result<Self, Self::StartupError> {
        let holder = Holder {
            node: endpoint.node().clone(),
            runtime: endpoint.session().clone(),
        };
        Ok(Self {
            grants: ActiveGrantTable::standard(holder.clone()),
            holder,
            authority: Arc::clone(&config.authority),
            storm: PlacementStormLimiter::new(config.storm_config),
            hydrated_scopes: BTreeSet::new(),
        })
    }

    fn advance(
        &mut self,
        input: HostInput<Self::Input>,
        step: &mut HostStep<'_, Self::Observation>,
    ) {
        let now = step.authority();
        let _clock_sync = self.authority.advance_clock(now);
        match input {
            HostInput::Tick(_) => {}
            HostInput::Local(SimCommand::Activate {
                scope,
                lease_term,
                mode,
            }) => {
                self.handle_activate(scope, lease_term, *mode, now, SimAcquireFault::Normal, step);
            }
            HostInput::Local(SimCommand::Reconcile { scope }) => {
                let read = block_ready(self.authority.observe(&scope)).expect("in-memory observe");
                let outcome = self.grants.reconcile_read(&scope, &read);
                if matches!(outcome, ReconcileOutcome::Evicted(_)) {
                    self.hydrated_scopes.remove(&scope);
                }
                step.observe(SimObservation::Reconciled { scope, outcome });
            }
            HostInput::Local(SimCommand::SendCommand {
                to,
                scope_name,
                expected_epoch,
            }) => {
                let payload = format!("{scope_name}:{}", expected_epoch.get());
                let datagram = Datagram::new(
                    Arc::from(payload.into_bytes().into_boxed_slice()),
                    Arc::from(b"sim-proof".as_slice()),
                );
                let enqueued = matches!(step.try_send(&to, datagram), Handoff::Enqueued);
                step.observe(SimObservation::CommandSent { enqueued });
            }
            HostInput::Local(SimCommand::AttemptUncertainActivate { scope, fault }) => {
                self.handle_activate(scope, 20, GrantAcquisitionMode::Acquire, now, fault, step);
            }
            HostInput::Packet { datagram, .. } => {
                let text = core::str::from_utf8(datagram.protected()).expect("utf8 packet");
                let (scope_name, epoch_str) =
                    text.split_once(':').expect("scope:epoch packet format");
                let scope = sim_scope(scope_name);
                let epoch = OwnershipEpoch::new(
                    epoch_str
                        .parse::<NonZeroU64>()
                        .expect("valid positive epoch"),
                );
                match self
                    .grants
                    .check_live(&scope, now, PlacementEpochFence::Exact(epoch))
                {
                    Ok(grant) => step.observe(SimObservation::InboundAdmitted {
                        scope,
                        epoch: grant.claim().epoch,
                    }),
                    Err(refusal) => step.observe(SimObservation::InboundRefused { scope, refusal }),
                }
            }
        }
    }
}

impl PlacedSimHost {
    fn handle_activate(
        &mut self,
        scope: PlacementScope,
        lease_term: u64,
        mode: GrantAcquisitionMode,
        now: AuthorityTime,
        fault: SimAcquireFault,
        step: &mut HostStep<'_, SimObservation>,
    ) {
        if self.storm.try_begin(&scope, now).is_err() {
            step.observe(SimObservation::ActivationDenied {
                scope,
                reason: DenialKind::Storm,
            });
            return;
        }
        let Ok(reserved) = self.grants.reserve_scope(scope.clone()) else {
            self.storm.finish_refused(scope.clone(), now);
            step.observe(SimObservation::ActivationDenied {
                scope,
                reason: DenialKind::Other,
            });
            return;
        };
        let acquire_result: Result<_, PlacementPortError<SimUncertainError>> = match fault {
            SimAcquireFault::Normal => block_ready(self.authority.acquire(sim_acquisition(
                scope.clone(),
                self.holder.clone(),
                lease_term,
                mode,
            )))
            .map_err(|err| match err {
                PlacementPortError::Membership(m) => PlacementPortError::Membership(m),
                PlacementPortError::Refused(r) => PlacementPortError::Refused(r),
                PlacementPortError::Fence(f) => PlacementPortError::Fence(f),
                PlacementPortError::CapacityExhausted => PlacementPortError::CapacityExhausted,
                PlacementPortError::Unavailable(never) | PlacementPortError::Uncertain(never) => {
                    match never {}
                }
            }),
            SimAcquireFault::UncertainBeforeCommit => {
                Err(PlacementPortError::Uncertain(SimUncertainError))
            }
            SimAcquireFault::UncertainAfterCommit => {
                drop(block_ready(self.authority.acquire(sim_acquisition(
                    scope.clone(),
                    self.holder.clone(),
                    lease_term,
                    mode,
                ))));
                Err(PlacementPortError::Uncertain(SimUncertainError))
            }
        };
        match acquire_result {
            Ok(grant) => {
                let epoch = grant.claim().epoch;
                reserved.promote_live(grant).expect("promote reserved slot");
                self.storm.finish_acquired(&scope);
                self.hydrated_scopes.insert(scope.clone());
                step.observe(SimObservation::Activated { scope, epoch });
            }
            Err(err) => {
                drop(reserved);
                self.storm.finish_refused(scope.clone(), now);
                let reason = match err {
                    PlacementPortError::Membership(_) => DenialKind::Membership,
                    PlacementPortError::Refused(OwnedPlacementRefusal::Held { .. }) => {
                        DenialKind::Held
                    }
                    PlacementPortError::Uncertain(_) => DenialKind::Uncertain,
                    _ => DenialKind::Other,
                };
                step.observe(SimObservation::ActivationDenied { scope, reason });
            }
        }
    }
}

fn start_host(sim: &mut ClusterSimulator<PlacedSimHost>, id: HostId) -> Endpoint {
    let events = sim.advance(ScenarioInput::Start(id)).expect("start host");
    let [ScenarioEvent::Started { endpoint, .. }] = events.as_slice() else {
        panic!("expected Started event: {events:?}");
    };
    endpoint.clone()
}

fn host_holder(endpoint: &Endpoint) -> Holder {
    Holder {
        node: endpoint.node().clone(),
        runtime: endpoint.session().clone(),
    }
}

fn first_observation(events: &[ScenarioEvent<SimObservation>]) -> &SimObservation {
    events
        .iter()
        .find_map(|ev| match ev {
            ScenarioEvent::Observed { observation, .. } => Some(observation),
            _ => None,
        })
        .expect("expected at least one host observation")
}

fn first_packet(events: &[ScenarioEvent<SimObservation>]) -> PacketId {
    events
        .iter()
        .find_map(|ev| match ev {
            ScenarioEvent::Enqueued { packet, .. } => Some(*packet),
            _ => None,
        })
        .expect("expected enqueued packet")
}

fn boot_admitted_cluster(
    host_count: usize,
    storm_config: PlacementStormConfig,
    initial_time: u64,
) -> (
    ClusterSimulator<PlacedSimHost>,
    Arc<InMemoryPlacementAuthority<StaticMembership>>,
    Vec<Endpoint>,
) {
    let authority = Arc::new(InMemoryPlacementAuthority::standard(
        StaticMembership::standard(),
    ));
    let config = SimHostConfig {
        authority: Arc::clone(&authority),
        storm_config,
    };
    let mut sim = ClusterSimulator::<PlacedSimHost>::new(vec![config; host_count], nzu(32))
        .expect("simulator");
    let _ = sim
        .advance(ScenarioInput::AdvanceAuthority(AuthorityTime(initial_time)))
        .expect("advance authority");
    let mut endpoints = Vec::with_capacity(host_count);
    for idx in 0..host_count {
        let ep = start_host(
            &mut sim,
            HostId::new(u32::try_from(idx).expect("small host index")),
        );
        authority
            .membership()
            .set_member(
                sim_deployment(),
                host_holder(&ep),
                MemberEligibility::Eligible,
            )
            .expect("admit host");
        endpoints.push(ep);
    }
    (sim, authority, endpoints)
}

fn activate_host(
    sim: &mut ClusterSimulator<PlacedSimHost>,
    host: HostId,
    scope: PlacementScope,
    lease_term: u64,
    mode: GrantAcquisitionMode,
) -> SimObservation {
    let events = sim
        .advance(ScenarioInput::Local {
            host,
            input: SimCommand::Activate {
                scope,
                lease_term,
                mode: Box::new(mode),
            },
        })
        .expect("activate");
    first_observation(&events).clone()
}

fn send_command(
    sim: &mut ClusterSimulator<PlacedSimHost>,
    from: HostId,
    to: &Endpoint,
    scope_name: &str,
    expected_epoch: OwnershipEpoch,
) -> PacketId {
    let events = sim
        .advance(ScenarioInput::Local {
            host: from,
            input: SimCommand::SendCommand {
                to: to.clone(),
                scope_name: String::from(scope_name),
                expected_epoch,
            },
        })
        .expect("send command");
    first_packet(&events)
}

fn build_poisoned_redirect_cache(
    redirect_from: &Endpoint,
    redirect_to: &Endpoint,
    route_time: RouteTime,
) -> RouteCache {
    let deployment = sim_deployment();
    let tenant = sim_tenant();
    let protocol = sim_protocol();
    let expires_at = AuthorityTime(500);
    let mut cache = RouteCache::new(
        deployment.clone(),
        tenant.clone(),
        RouteCacheConfig::standard(),
    );
    let redir = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment: deployment.clone(),
            tenant: tenant.clone(),
            node: redirect_from.node().clone(),
            runtime: redirect_from.session().clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(nz64(1)),
                sequence: 0,
            },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Redirect {
                target: redirect_to.node().clone(),
            },
            ttl_millis: nz64(5_000),
            expires_at,
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid redirect adv");
    let direct = NodeAdvertisement::new(
        NodeAdvertisementInput {
            deployment,
            tenant,
            node: redirect_to.node().clone(),
            runtime: redirect_to.session().clone(),
            version: AdvertisementVersion {
                epoch: DiscoveryEpoch::Fenced(nz64(1)),
                sequence: 0,
            },
            wire_version: nz64(1),
            route: AdvertisementRouteInput::Direct {
                endpoints: vec![
                    AdvertisementEndpoint::try_from("bombay/v1/sim-placement-dep/host-1")
                        .expect("endpoint"),
                ],
                protocols: vec![AdvertisedProtocol {
                    protocol,
                    schema_version: nz64(1),
                }],
                forwarding: ForwardingSupport::Disabled,
            },
            ttl_millis: nz64(5_000),
            expires_at,
        },
        AdvertisementLimits::standard(),
    )
    .expect("valid direct adv");
    assert_eq!(
        cache
            .apply_advertisement(redir, expires_at, route_time)
            .outcome,
        RouteUpdateOutcome::Accepted
    );
    assert_eq!(
        cache
            .apply_advertisement(direct, expires_at, route_time)
            .outcome,
        RouteUpdateOutcome::Accepted
    );
    cache
}

#[test]
fn sim_concurrent_absent_actor_storm_elects_one_winner_and_bounds_retries() {
    let storm_config = PlacementStormConfig::standard()
        .with_max_burst_acquisitions(nzu(3))
        .with_window_ticks(nz64(100))
        .with_refusal_cooldown_ticks(nz64(25))
        .with_max_negative_scopes(nzu(4));
    let (mut sim, _authority, _eps) = boot_admitted_cluster(3, storm_config, 10);

    // All 3 hosts race for the same absent scope -> exactly 1 winner, 2 Held refusals.
    let contested = sim_scope("hot-entity");
    let mut winners = 0_usize;
    let mut held_refusals = 0_usize;
    for host in [HOST_0, HOST_1, HOST_2] {
        match activate_host(
            &mut sim,
            host,
            contested.clone(),
            30,
            GrantAcquisitionMode::Acquire,
        ) {
            SimObservation::Activated { .. } => winners += 1,
            SimObservation::ActivationDenied {
                reason: DenialKind::Held,
                ..
            } => held_refusals += 1,
            other => panic!("unexpected race observation: {other:?}"),
        }
    }
    assert_eq!(winners, 1);
    assert_eq!(held_refusals, 2);

    // Immediate retry on loser HOST_1 is shed by negative cooldown (Storm) without hitting Held.
    let retry_obs = activate_host(
        &mut sim,
        HOST_1,
        contested,
        30,
        GrantAcquisitionMode::Acquire,
    );
    assert!(matches!(
        retry_obs,
        SimObservation::ActivationDenied {
            reason: DenialKind::Storm,
            ..
        }
    ));

    // High-cardinality distinct-ID storm on HOST_2 hits burst ceiling of 3 (1 already spent above).
    let mut storm_shed = 0_usize;
    for idx in 0..8_u32 {
        let obs = activate_host(
            &mut sim,
            HOST_2,
            sim_scope(&format!("absent-{idx}")),
            30,
            GrantAcquisitionMode::Acquire,
        );
        if matches!(
            obs,
            SimObservation::ActivationDenied {
                reason: DenialKind::Storm,
                ..
            }
        ) {
            storm_shed += 1;
        }
    }
    assert_eq!(storm_shed, 6);
}

#[test]
fn sim_partition_supersession_and_expiry_reject_stale_holder_admission() {
    let (mut sim, _authority, eps) = boot_admitted_cluster(3, PlacementStormConfig::standard(), 10);
    let [ep0, ep1, _ep2] = eps.as_slice() else {
        panic!("expected 3 endpoints");
    };

    let target_scope = sim_scope("partitioned-account");
    let SimObservation::Activated { epoch: e1, .. } = activate_host(
        &mut sim,
        HOST_0,
        target_scope.clone(),
        20,
        GrantAcquisitionMode::Acquire,
    ) else {
        panic!("expected host 0 activation");
    };

    for (from, to) in [(HOST_0, HOST_1), (HOST_1, HOST_0)] {
        let _ = sim
            .advance(ScenarioInput::SetLink {
                from,
                to,
                state: LinkState::Partitioned,
            })
            .expect("partition");
    }

    let claim_0 = PlacementClaim {
        scope: target_scope.clone(),
        holder: host_holder(ep0),
        epoch: e1,
    };
    let SimObservation::Activated { epoch: e2, .. } = activate_host(
        &mut sim,
        HOST_1,
        target_scope.clone(),
        20,
        GrantAcquisitionMode::Supersede { expected: claim_0 },
    ) else {
        panic!("expected host 1 supersession");
    };
    assert!(e2 > e1);

    let packet_id = send_command(&mut sim, HOST_2, ep0, "partitioned-account", e1);

    let _ = sim
        .advance(ScenarioInput::AdvanceAuthority(AuthorityTime(35)))
        .expect("t=35");
    let delivered = sim
        .advance(ScenarioInput::Packet {
            id: packet_id,
            action: PacketAction::Deliver,
        })
        .expect("deliver stale packet");
    assert!(matches!(
        first_observation(&delivered),
        SimObservation::InboundRefused {
            refusal: PlacementAdmissionRefusal::Expired { .. },
            ..
        }
    ));

    let reconciled = sim
        .advance(ScenarioInput::Local {
            host: HOST_0,
            input: SimCommand::Reconcile {
                scope: target_scope,
            },
        })
        .expect("reconcile host 0");
    assert!(matches!(
        first_observation(&reconciled),
        SimObservation::Reconciled {
            outcome: ReconcileOutcome::Evicted(_),
            ..
        }
    ));

    let part_pkt = send_command(&mut sim, HOST_0, ep1, "partitioned-account", e1);
    let dropped = sim
        .advance(ScenarioInput::Packet {
            id: part_pkt,
            action: PacketAction::Deliver,
        })
        .expect("deliver over partition");
    assert!(dropped.iter().any(|ev| matches!(
        ev,
        ScenarioEvent::Dropped {
            reason: DropReason::Partitioned,
            ..
        }
    )));
}

#[test]
fn sim_crash_restart_session_retirement_and_uncertain_conservation() {
    let authority = Arc::new(InMemoryPlacementAuthority::standard(
        StaticMembership::standard(),
    ));
    let config = SimHostConfig {
        authority: Arc::clone(&authority),
        storm_config: PlacementStormConfig::standard(),
    };
    let mut sim =
        ClusterSimulator::<PlacedSimHost>::new(vec![config], nzu(16)).expect("1-host sim");
    let _ = sim
        .advance(ScenarioInput::AdvanceAuthority(AuthorityTime(5)))
        .expect("t=5");
    let ep_first = start_host(&mut sim, HOST_0);
    let holder_first = host_holder(&ep_first);

    authority
        .membership()
        .set_node_member(
            sim_deployment(),
            holder_first.node.clone(),
            MemberEligibility::Eligible,
        )
        .expect("admit node");

    let target_scope = sim_scope("crash-restart-entity");
    let SimObservation::Activated { epoch: e1, .. } = activate_host(
        &mut sim,
        HOST_0,
        target_scope.clone(),
        10,
        GrantAcquisitionMode::Acquire,
    ) else {
        panic!("expected activation");
    };

    let _ = sim.advance(ScenarioInput::Crash(HOST_0)).expect("crash");
    authority
        .membership()
        .set_member(
            sim_deployment(),
            holder_first.clone(),
            MemberEligibility::Refused(MembershipRefusal::SessionRetired),
        )
        .expect("retire old session");
    let renew_retired = block_ready(authority.renew(GrantRenewal {
        claim: PlacementClaim {
            scope: target_scope.clone(),
            holder: holder_first,
            epoch: e1,
        },
        term: nz64(30),
    }));
    assert!(matches!(
        renew_retired,
        Err(PlacementPortError::Membership(
            MembershipRefusal::SessionRetired
        ))
    ));

    let _ = sim
        .advance(ScenarioInput::AdvanceAuthority(AuthorityTime(20)))
        .expect("t=20");
    let ep_second = start_host(&mut sim, HOST_0);
    assert_ne!(ep_first.session(), ep_second.session());

    let SimObservation::Activated { epoch: e2, .. } = activate_host(
        &mut sim,
        HOST_0,
        target_scope,
        15,
        GrantAcquisitionMode::Acquire,
    ) else {
        panic!("expected second boot activation");
    };
    assert!(e2 > e1);
    assert_uncertain_activation_conservation(&mut sim, &authority, &ep_second);
}

fn assert_uncertain_activation_conservation(
    sim: &mut ClusterSimulator<PlacedSimHost>,
    authority: &Arc<InMemoryPlacementAuthority<StaticMembership>>,
    ep_second: &Endpoint,
) {
    let unc_scope = sim_scope("uncertain-entity");
    let unc_events = sim
        .advance(ScenarioInput::Local {
            host: HOST_0,
            input: SimCommand::AttemptUncertainActivate {
                scope: unc_scope.clone(),
                fault: SimAcquireFault::UncertainAfterCommit,
            },
        })
        .expect("uncertain attempt");
    assert_eq!(
        first_observation(&unc_events),
        &SimObservation::ActivationDenied {
            scope: unc_scope.clone(),
            reason: DenialKind::Uncertain,
        }
    );
    // Verify HOST_0 did NOT hydrate locally despite authority committing: inbound admission is refused as Vacant.
    let unc_packet = send_command(
        sim,
        HOST_0,
        ep_second,
        "uncertain-entity",
        OwnershipEpoch::new(nz64(1)),
    );
    let deliver_unc = sim
        .advance(ScenarioInput::Packet {
            id: unc_packet,
            action: PacketAction::Deliver,
        })
        .expect("deliver to HOST_0");
    assert!(matches!(
        first_observation(&deliver_unc),
        SimObservation::InboundRefused {
            refusal: PlacementAdmissionRefusal::Vacant { .. },
            ..
        }
    ));
    let reobserved = block_ready(authority.observe(&unc_scope)).expect("re-observe");
    assert!(
        reobserved
            .check_admission(
                &unc_scope,
                &host_holder(ep_second),
                PlacementEpochFence::Any
            )
            .is_ok()
    );

    // Also verify UncertainBeforeCommit refuses without hydrating and leaves authority vacant.
    let unc_before_scope = sim_scope("uncertain-before-commit");
    let unc_before = sim
        .advance(ScenarioInput::Local {
            host: HOST_0,
            input: SimCommand::AttemptUncertainActivate {
                scope: unc_before_scope.clone(),
                fault: SimAcquireFault::UncertainBeforeCommit,
            },
        })
        .expect("uncertain before commit");
    assert_eq!(
        first_observation(&unc_before),
        &SimObservation::ActivationDenied {
            scope: unc_before_scope.clone(),
            reason: DenialKind::Uncertain,
        }
    );
    let before_obs = block_ready(authority.observe(&unc_before_scope)).expect("observe");
    assert!(matches!(
        before_obs.check_admission(
            &unc_before_scope,
            &host_holder(ep_second),
            PlacementEpochFence::Any
        ),
        Err(PlacementAdmissionRefusal::Vacant { last_issued: None })
    ));
}

#[test]
fn sim_poisoned_route_cache_redirect_never_overrides_placement_grant() {
    let (mut sim, authority, eps) = boot_admitted_cluster(3, PlacementStormConfig::standard(), 10);
    let [ep0, ep1, ep2] = eps.as_slice() else {
        panic!("expected 3 endpoints");
    };

    let target_scope = sim_scope("route-cache-entity");
    let SimObservation::Activated { epoch: e1, .. } = activate_host(
        &mut sim,
        HOST_0,
        target_scope.clone(),
        30,
        GrantAcquisitionMode::Acquire,
    ) else {
        panic!("expected host 0 activation");
    };

    let deployment = sim_deployment();
    let tenant = sim_tenant();
    let protocol = sim_protocol();
    let route_time = RouteTime {
        monotonic_millis: 100,
        authority: AuthorityTime(10),
    };
    let mut cache = build_poisoned_redirect_cache(ep2, ep1, route_time);
    let req = CompatibilityRequirement {
        deployment: &deployment,
        tenant: &tenant,
        wire_version: nz64(1),
        protocol: &protocol,
        schema_version: nz64(1),
    };
    let hinted = match cache.resolve(ep2.node(), &req, route_time) {
        RouteResolution::Ready { advertisement, .. } => Holder {
            node: advertisement.node().clone(),
            runtime: advertisement.runtime().clone(),
        },
        other => panic!("expected Ready poisoned hint: {other:?}"),
    };
    assert_eq!(hinted, host_holder(ep1));

    let read = block_ready(authority.observe(&target_scope)).expect("observe");
    assert_eq!(
        read.check_admission(&target_scope, &hinted, PlacementEpochFence::Any),
        Err(PlacementAdmissionRefusal::WrongHost {
            expected: Box::new(host_holder(ep0)),
            actual: Box::new(host_holder(ep1)),
        })
    );

    let hop2_rt = cache
        .active_runtime(ep2.node())
        .cloned()
        .expect("hop 2 active");
    let hop1_rt = cache
        .active_runtime(ep1.node())
        .cloned()
        .expect("hop 1 active");
    cache.invalidate(ep2.node(), &hop2_rt);
    cache.invalidate(ep1.node(), &hop1_rt);
    assert!(cache.active_runtime(ep2.node()).is_none());
    assert!(cache.active_runtime(ep1.node()).is_none());
    assert!(matches!(
        cache.resolve(ep2.node(), &req, route_time),
        RouteResolution::StaleRoute { .. }
    ));

    let send_ok = sim
        .advance(ScenarioInput::Local {
            host: HOST_2,
            input: SimCommand::SendCommand {
                to: ep0.clone(),
                scope_name: String::from("route-cache-entity"),
                expected_epoch: e1,
            },
        })
        .expect("send to authoritative host 0");
    let ok_pkt = first_packet(&send_ok);
    let admitted = sim
        .advance(ScenarioInput::Packet {
            id: ok_pkt,
            action: PacketAction::Deliver,
        })
        .expect("deliver to authoritative host 0");
    assert_eq!(
        first_observation(&admitted),
        &SimObservation::InboundAdmitted {
            scope: target_scope,
            epoch: e1,
        }
    );
}

#[test]
fn sim_route_cache_non_authority_direct_node_hint_also_rejected() {
    let (mut sim, _authority, eps) = boot_admitted_cluster(2, PlacementStormConfig::standard(), 10);
    let [_ep0, ep1] = eps.as_slice() else {
        panic!("expected 2 endpoints");
    };

    let target_scope = sim_scope("direct-hint-entity");
    let SimObservation::Activated { epoch: e1, .. } = activate_host(
        &mut sim,
        HOST_0,
        target_scope,
        20,
        GrantAcquisitionMode::Acquire,
    ) else {
        panic!("expected activation");
    };

    let send_wrong = sim
        .advance(ScenarioInput::Local {
            host: HOST_0,
            input: SimCommand::SendCommand {
                to: ep1.clone(),
                scope_name: String::from("direct-hint-entity"),
                expected_epoch: e1,
            },
        })
        .expect("send to wrong host");
    let wrong_pkt = first_packet(&send_wrong);
    let refused = sim
        .advance(ScenarioInput::Packet {
            id: wrong_pkt,
            action: PacketAction::Deliver,
        })
        .expect("deliver to wrong host");
    assert!(matches!(
        first_observation(&refused),
        SimObservation::InboundRefused {
            refusal: PlacementAdmissionRefusal::Vacant { .. },
            ..
        }
    ));
}
