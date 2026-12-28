//! Planned migration of one durable Entity between two hosts (`FAIL-07`, `F-40`, `F-41`).
//!
//! HOST and REPLACEMENT share one in-memory store behind one in-memory placement authority,
//! which serves as both their `Assignments` and their `MigrationAuthorityPort`. Every request
//! runs in its own task, so a command queues behind an in-flight turn. HOST's guarded writes
//! reach the store only when the test serves them.

use core::num::NonZeroU64;
use core::sync::atomic::Ordering;
use core::time::Duration;
use std::sync::Arc;

use bombay_durable_drivers::memory::InMemoryStore;
use futures_util::TryStreamExt;
use mnesis::Version;
use mnesis_store::inbox::{CommandCommit, CommandKey, GuardedCommit, PolicyInbox};
use mnesis_store::{RawEventStore, Store};
use tokio::runtime::Handle as TokioHandle;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, timeout};

use crate::address::ApplicationAddresses;
use crate::application::MailboxCapacity;
use crate::domain::durable::StreamVersion;
use crate::domain::placement::{MigrationGateRefusal, MigrationStartRefusal, QuiescenceRefusal};
use crate::durable::family_port::{FamilyHandle, HostedFamily};
use crate::durable::placement::{
    AdmissionRefusal, FenceRefusal, Holder, InMemoryAssignmentError, PlacementClaim, PlacementScope,
};
use crate::durable::{
    AssignedKeys, AuthorityError, BarrierPending, Decision, Entities, EntityError, EntityRef,
    HostingEpoch, QuiesceError, Resolution, WithMigration,
};
use crate::entity::durable::DurableEntity;
use crate::entity::{
    DirectoryConfig, EntityCapacity, EntityHost, EntityRetirementError, EntityShutdown,
    HostIdentity, InstalledEntityFamily,
};
use crate::placement::{InMemoryPlacementAuthority, StaticMembership};
use crate::ports::identity::{AuthorityTime, RuntimeSessionId};
use crate::ports::placement::{
    AbortOutcome, AttemptEnd, HandoffRecord, MemberEligibility, MigrationAuthorityPort,
    MigrationPortError, MigrationRead, MigrationRefusal, MigrationStanding, PlacementAuthorityPort,
    QuiescedImage, SourceFreeze,
};
use crate::topology::AppSpaces;

use super::super::native::inbox::{Counts, Observed, Pending, StoredWrite};
use super::super::native::{
    CHANGE, Command, Observations, Rejection, Wallet, WalletPort, entity, migratable, namespace,
};
use super::super::{Counter, DEADLINE};

mod late;

type PlannedPort = WalletPort<Observed, String, InMemoryPlacementAuthority, WithMigration>;
type Wallets = EntityRef<Wallet<String>>;
type Failure = EntityError<Wallet<String>>;
type Handled = Result<Decision<Counter, Rejection>, Failure>;
type Quiesced = Result<QuiescedImage, QuiesceError>;

const HOST_NODE: &str = "EG5vZGUAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const REPLACEMENT_NODE: &str = "EC5vZGViAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
/// The standard durable lease term, in authority-clock ticks.
const TERM: NonZeroU64 = NonZeroU64::new(10).expect("positive lease term");
/// Long enough for every runnable task of the current-thread runtime to reach its next wait.
const SETTLE: Duration = Duration::from_millis(50);

fn holder(node: &str, session: &str) -> Holder {
    Holder {
        node: node.parse().expect("fixture node"),
        runtime: RuntimeSessionId::try_from(Box::<str>::from(session)).expect("fixture session"),
    }
}

fn host_holder() -> Holder {
    holder(HOST_NODE, "host")
}

fn restarted_holder() -> Holder {
    holder(HOST_NODE, "host-restarted")
}

fn replacement_holder() -> Holder {
    holder(REPLACEMENT_NODE, "replacement")
}

fn scope(id: &str) -> PlacementScope {
    namespace().placement(&entity(id)).expect("fixture scope")
}

fn attempt(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("positive attempt")
}

fn version(value: u64) -> Option<Version> {
    Version::new(value)
}

/// How HOST's family answers an ordered processing fence.
#[derive(Clone, Copy)]
enum HostFence {
    Ordered,
    /// Every fence loses its acknowledgement (`DurableEntity::losing_fence`).
    Losing,
}

/// Whether HOST's guarded writes wait for the test to serve them.
#[derive(Clone, Copy)]
enum HostWrites {
    Served,
    /// HOST's writes commit straight to the store.
    Direct,
}

/// One installed durable family on one authenticated host.
struct PlannedHost {
    family: InstalledEntityFamily<DurableEntity<PlannedPort>>,
    port: PlannedPort,
    holder: Holder,
    allocations: ApplicationAddresses,
    counts: Arc<Counts>,
}

impl PlannedHost {
    fn boot(
        store: Observed,
        authority: &InMemoryPlacementAuthority,
        holder: Holder,
        fence: HostFence,
    ) -> Self {
        let counts = Arc::clone(&store.counts);
        let namespace = namespace();
        let identity = HostIdentity {
            deployment: namespace.deployment().clone(),
            holder: holder.clone(),
        };
        let port = migratable(
            Store::new(store),
            namespace,
            authority.clone(),
            AssignedKeys::Shared,
        );
        let allocations = ApplicationAddresses::new();
        let definition = match fence {
            HostFence::Ordered => DurableEntity::new(port.clone()),
            HostFence::Losing => DurableEntity::new(port.clone()).losing_fence(),
        };
        let family = InstalledEntityFamily::install(
            definition,
            DirectoryConfig::default(),
            EntityCapacity::standard(),
            Arc::new(AppSpaces::default()),
            &EntityHost {
                allocations: allocations.clone(),
                executor: TokioHandle::current(),
                mailbox_capacity: MailboxCapacity::default(),
                identity: Some(Arc::new(identity)),
            },
        );
        Self {
            family,
            port,
            holder,
            allocations,
            counts,
        }
    }

    fn wallet(&self, id: &str) -> Arc<Wallets> {
        let family = HostedFamily::new(
            self.family.entities(),
            self.port.clone(),
            self.allocations.clone(),
        );
        Arc::new(Entities::new(FamilyHandle::new(family)).get(id))
    }

    async fn stop(self) {
        let retired = self.family.retire(Instant::now() + DEADLINE).await;
        assert!(
            matches!(retired.shutdown(), EntityShutdown::Settled { .. }),
            "the family retires settled: {:?}",
            retired.shutdown()
        );
    }
}

struct PlannedScenario {
    raw: Store<InMemoryStore>,
    authority: InMemoryPlacementAuthority,
    submit: mpsc::Sender<Pending>,
    service: mpsc::Receiver<Pending>,
    host: Option<PlannedHost>,
    replacement: PlannedHost,
    decisions: Arc<Observations>,
}

impl PlannedScenario {
    fn boot() -> Self {
        Self::boot_with(HostFence::Ordered, HostWrites::Served)
    }

    fn boot_direct() -> Self {
        Self::boot_with(HostFence::Ordered, HostWrites::Direct)
    }

    fn boot_with(fence: HostFence, writes: HostWrites) -> Self {
        let raw = InMemoryStore::new().into_store();
        let membership = StaticMembership::standard();
        for member in [host_holder(), restarted_holder(), replacement_holder()] {
            membership
                .set_member(
                    namespace().deployment().clone(),
                    member,
                    MemberEligibility::Eligible,
                )
                .expect("admit member");
        }
        let authority = InMemoryPlacementAuthority::standard(membership);
        let (submit, service) = mpsc::channel(1);
        let host_store = match writes {
            HostWrites::Served => Self::served(&raw, &submit),
            HostWrites::Direct => Observed::new(raw.clone()),
        };
        let host = PlannedHost::boot(host_store, &authority, host_holder(), fence);
        let replacement = PlannedHost::boot(
            Observed::new(raw.clone()),
            &authority,
            replacement_holder(),
            HostFence::Ordered,
        );
        Self {
            raw,
            authority,
            submit,
            service,
            host: Some(host),
            replacement,
            decisions: Arc::default(),
        }
    }

    /// A HOST store whose guarded writes wait for the test to serve them.
    fn served(raw: &Store<InMemoryStore>, submit: &mpsc::Sender<Pending>) -> Observed {
        let mut store = Observed::new(raw.clone());
        store.gate = Some(submit.clone());
        store
    }

    fn host(&self) -> &PlannedHost {
        self.host.as_ref().expect("HOST is running")
    }

    fn change(&self) -> Command {
        Command::of(CHANGE, &self.decisions)
    }

    fn spawn(&self, wallet: &Arc<Wallets>) -> JoinHandle<Handled> {
        let wallet = Arc::clone(wallet);
        let command = self.change();
        tokio::spawn(async move { wallet.handle::<Command, 0>(command).await })
    }

    fn spawn_quiesce(wallet: &Arc<Wallets>, freeze: &SourceFreeze) -> JoinHandle<Quiesced> {
        let wallet = Arc::clone(wallet);
        let freeze = freeze.clone();
        tokio::spawn(async move { wallet.quiesce(&freeze).await })
    }

    /// The next guarded HOST write, held in flight.
    async fn held(&mut self) -> Pending {
        timeout(DEADLINE, self.service.recv())
            .await
            .expect("a HOST write reaches the store")
            .expect("the service channel stays open")
    }

    async fn land(&self, pending: Pending) {
        let commit = pending.write.apply(self.raw.raw()).await;
        assert!(
            pending.ack.send(commit).is_ok(),
            "the HOST turn awaits its acknowledgement"
        );
    }

    /// Run one HOST command to completion, serving its write.
    async fn commit(&mut self, wallet: &Arc<Wallets>) -> Handled {
        let turn = self.spawn(wallet);
        let pending = self.held().await;
        self.land(pending).await;
        turn.await.expect("the HOST turn joins")
    }

    async fn claim(&self, id: &str) -> PlacementClaim {
        PlacementAuthorityPort::observe(&self.authority, &scope(id))
            .await
            .expect("observe")
            .grant()
            .expect("a live lease")
            .claim()
            .clone()
    }

    /// Freeze `id`'s current holder for a handoff to REPLACEMENT.
    async fn freeze(&self, id: &str, value: u64) -> SourceFreeze {
        let freeze = SourceFreeze::new(
            attempt(value),
            self.claim(id).await,
            self.replacement.holder.clone(),
        )
        .expect("distinct target");
        MigrationAuthorityPort::freeze(&self.authority, freeze.clone())
            .await
            .expect("the freeze commits");
        freeze
    }

    async fn migration(&self, id: &str) -> MigrationRead {
        MigrationAuthorityPort::migration(&self.authority, &scope(id))
            .await
            .expect("migration read")
    }

    async fn events(&self, id: &str) -> usize {
        self.raw
            .raw()
            .read_stream(&namespace().stream(&entity(id)), Version::INITIAL)
            .await
            .expect("history")
            .try_collect::<Vec<_>>()
            .await
            .expect("readable events")
            .len()
    }

    async fn store_epoch(&self, id: &str) -> Option<NonZeroU64> {
        self.raw
            .raw()
            .read_policy(&namespace().stream(&entity(id)), None)
            .await
            .expect("policy read")
            .epoch
    }

    async fn crash_host(&mut self) {
        self.host.take().expect("HOST is running").stop().await;
    }

    fn restart_host(&mut self) {
        assert!(self.host.is_none(), "HOST restarts after its crash");
        self.host = Some(PlannedHost::boot(
            Self::served(&self.raw, &self.submit),
            &self.authority,
            restarted_holder(),
            HostFence::Ordered,
        ));
    }

    async fn shut_down(self) {
        if let Some(host) = self.host {
            host.stop().await;
        }
        self.replacement.stop().await;
    }
}

fn changed(outcome: Handled) -> u32 {
    match outcome {
        Ok(Decision::Changed(Counter(value))) => value,
        other => panic!("the command must commit a change: {other:?}"),
    }
}

fn blocked(failure: &Failure) -> AdmissionRefusal {
    let EntityError::Store(resolution) = failure else {
        panic!("the command must be refused at admission: {failure:?}");
    };
    let Resolution::Authority(AuthorityError::Blocked { reason, .. }) = &**resolution else {
        panic!("the command must be refused at admission: {failure:?}");
    };
    *reason
}

fn reserve_refusal(failure: &Failure) -> &InMemoryAssignmentError {
    let EntityError::Store(resolution) = failure else {
        panic!("the claim must be refused at reserve: {failure:?}");
    };
    let Resolution::Authority(AuthorityError::Reserve(refusal)) = &**resolution else {
        panic!("the claim must be refused at reserve: {failure:?}");
    };
    refusal
        .downcast_ref()
        .expect("the placement authority's own refusal")
}

fn assert_regressed(failure: &Failure, floor: Option<Version>, actual: Option<Version>) {
    let EntityError::Store(resolution) = failure else {
        panic!("the writer must refuse a regressed head: {failure:?}");
    };
    let Resolution::Regressed {
        floor: refused_floor,
        actual: refused_actual,
    } = &**resolution
    else {
        panic!("the writer must refuse a regressed head: {failure:?}");
    };
    assert_eq!((*refused_floor, *refused_actual), (floor, actual));
}

fn cut_over(read: &MigrationRead) -> &HandoffRecord {
    let Some(AttemptEnd::CutOver(record)) = &read.last else {
        panic!("the attempt must end in a cutover: {read:?}");
    };
    record
}

/// `C-07a`: a turn admitted before the freeze settles before quiescence, the commands queued
/// behind it are refused, and REPLACEMENT adopts the recorded version.
#[tokio::test]
async fn c07a_the_turn_in_flight_settles_before_quiescence_and_replacement_adopts_its_version() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);

    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let queued = scenario.spawn(&host);
    sleep(SETTLE).await;
    let quiescing = PlannedScenario::spawn_quiesce(&host, &freeze);
    sleep(SETTLE).await;
    assert!(
        !quiescing.is_finished(),
        "the barrier waits for the turn admitted before the freeze"
    );

    scenario.land(held).await;
    assert_eq!(changed(in_flight.await.expect("joined")), 2);
    let refused = queued
        .await
        .expect("joined")
        .expect_err("a command queued behind the freeze is refused");
    assert_eq!(blocked(&refused), AdmissionRefusal::Frozen(freeze.id()));
    let image = quiescing
        .await
        .expect("joined")
        .expect("quiescence records");
    assert_eq!(
        image,
        QuiescedImage {
            migration: freeze.id(),
            recovery: StreamVersion::new(2),
        }
    );

    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        3
    );
    assert_eq!(scenario.events("wallet").await, 3);
    assert_eq!(scenario.decisions.decisions(), 3, "no command ran twice");
    let read = scenario.migration("wallet").await;
    let record = cut_over(&read);
    assert_eq!(record.recovery, StreamVersion::new(2));
    assert_eq!(record.source, *freeze.source());
    assert_eq!(record.claim.holder, scenario.replacement.holder);
    assert_eq!(read.active, None);
    scenario.shut_down().await;
}

/// `C-07b` (`F-40`): a source that crashed after the freeze blocks REPLACEMENT until its lease
/// lapses; the lapse failover then ends the attempt as overtaken.
#[tokio::test]
async fn c07b_a_crashed_frozen_source_blocks_replacement_until_its_lease_lapses() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    drop(host);
    scenario.crash_host().await;

    let replacement = scenario.replacement.wallet("wallet");
    let refused = replacement
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("an unquiesced live source is not superseded");
    assert!(
        matches!(
            reserve_refusal(&refused),
            InMemoryAssignmentError::SourceNotQuiesced(id) if *id == freeze.id()
        ),
        "{refused:?}"
    );

    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past the source lease");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    let read = scenario.migration("wallet").await;
    let Some(AttemptEnd::Overtaken {
        freeze: overtaken,
        epoch,
    }) = &read.last
    else {
        panic!("the lapse failover overtakes the attempt: {read:?}");
    };
    assert_eq!(overtaken, &freeze);
    assert_eq!(epoch.get().get(), 2);
    assert_eq!((read.active, read.handoff), (None, None));
    scenario.shut_down().await;
}

/// `C-07c`: HOST crashes after recording quiescence; REPLACEMENT adopts the recorded version.
#[tokio::test]
async fn c07c_replacement_adopts_the_recorded_version_after_the_source_crashed() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let image = host.quiesce(&freeze).await.expect("quiescence records");
    assert_eq!(image.recovery, StreamVersion::new(1));
    drop(host);
    scenario.crash_host().await;

    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );
    let read = scenario.migration("wallet").await;
    assert_eq!(cut_over(&read).recovery, StreamVersion::new(1));
    assert_eq!(scenario.events("wallet").await, 2);
    scenario.shut_down().await;
}

/// `C-07d` (`F-41`): after REPLACEMENT confirms, a restarted HOST's late abort returns the
/// cutover and its reserve is fenced by the handoff.
#[tokio::test]
async fn c07d_a_restarted_source_learns_the_cutover_and_is_fenced_by_the_handoff() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let _image = host.quiesce(&freeze).await.expect("quiescence records");
    drop(host);
    scenario.crash_host().await;
    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        2
    );

    scenario.restart_host();
    let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
        .await
        .expect("a late abort answers");
    let AbortOutcome::CutOver(record) = &abort else {
        panic!("a late abort must return the cutover: {abort:?}");
    };
    assert_eq!(record.claim.holder, scenario.replacement.holder);
    assert_eq!(record.recovery, StreamVersion::new(1));

    let restarted = scenario.host().wallet("wallet");
    let refused = restarted
        .handle::<Command, 0>(scenario.change())
        .await
        .expect_err("the handed-off source node is fenced");
    assert!(
        matches!(
            reserve_refusal(&refused),
            InMemoryAssignmentError::HandedOff(id) if *id == freeze.id()
        ),
        "{refused:?}"
    );
    assert_eq!(
        scenario.claim("wallet").await.holder,
        scenario.replacement.holder
    );
    assert_eq!(scenario.events("wallet").await, 2);
    scenario.shut_down().await;
}

/// `C-07e`: an abort before REPLACEMENT reserves reopens HOST, whose resident writer commits
/// the next command at the next version without a new epoch.
#[tokio::test]
async fn c07e_an_abort_before_the_reserve_reopens_the_resident_source() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let image = host.quiesce(&freeze).await.expect("quiescence records");
    assert_eq!(image.recovery, StreamVersion::new(1));
    let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
        .await
        .expect("abort answers");
    assert_eq!(abort, AbortOutcome::Reopened);

    assert_eq!(changed(scenario.commit(&host).await), 2);
    let transfers = scenario.host().counts.transfers.load(Ordering::Relaxed);
    assert_eq!(transfers, 1, "the resident writer keeps its epoch");
    assert_eq!(
        scenario.store_epoch("wallet").await.map(NonZeroU64::get),
        Some(1)
    );
    drop(host);
    scenario.shut_down().await;
}

/// `C-07f`: an uncertain HOST write that lands after quiescence but before the transfer raises
/// the head; a retry returns the recorded image, REPLACEMENT adopts the higher head, and an e1
/// commit delayed past the transfer is fenced by the store.
#[tokio::test]
async fn c07f_an_uncertain_write_landing_before_the_transfer_is_adopted_and_later_ones_fenced() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);

    let uncertain = scenario.spawn(&host);
    let Pending { write, ack } = scenario.held().await;
    drop(ack);
    let outcome = uncertain.await.expect("joined");
    assert!(
        matches!(&outcome, Err(EntityError::Uncertain { .. })),
        "the caller keeps an uncertain outcome: {outcome:?}"
    );

    let freeze = scenario.freeze("wallet", 1).await;
    let image = host.quiesce(&freeze).await.expect("quiescence records");
    assert_eq!(image.recovery, StreamVersion::new(1));
    let landed = write.apply(scenario.raw.raw()).await;
    assert!(
        matches!(
            landed,
            Ok(GuardedCommit::Checked(CommandCommit::Committed(_)))
        ),
        "the uncertain e1 write lands before the transfer"
    );
    let retried = host.quiesce(&freeze).await.expect("the retry answers");
    assert_eq!(retried, image, "the retry returns the recorded image");

    let replacement = scenario.replacement.wallet("wallet");
    assert_eq!(
        changed(replacement.handle::<Command, 0>(scenario.change()).await),
        3
    );
    let delayed = StoredWrite {
        stream: write.stream.clone(),
        revision: write.revision,
        key: CommandKey {
            id: [9; 32],
            fingerprint: [9; 32],
        },
        epoch: write.epoch,
        expected: version(3),
        events: write.events.clone(),
        record: write.record.clone(),
    };
    let fenced = delayed.apply(scenario.raw.raw()).await;
    let Ok(GuardedCommit::Checked(CommandCommit::StaleAuthority { current })) = fenced else {
        panic!("a delayed e1 commit after the transfer is fenced");
    };
    assert_eq!(current.map(NonZeroU64::get), Some(2));
    assert_eq!(scenario.events("wallet").await, 3);
    drop(host);
    scenario.shut_down().await;
}

/// `C-07g`: quiescence names the source host and the committed freeze, and admission stays
/// closed to HOST under the freeze whether it is resident or cold.
#[tokio::test]
async fn c07g_quiescence_needs_the_source_and_the_freeze_and_the_frozen_source_stays_closed() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let premature = SourceFreeze::new(
        attempt(1),
        scenario.claim("wallet").await,
        scenario.replacement.holder.clone(),
    )
    .expect("distinct target");
    let before = host.quiesce(&premature).await;
    assert!(matches!(before, Err(QuiesceError::NotFrozen)), "{before:?}");

    let freeze = scenario.freeze("wallet", 1).await;
    let other = SourceFreeze::new(
        attempt(2),
        freeze.source().clone(),
        scenario.replacement.holder.clone(),
    )
    .expect("distinct target");
    let unfrozen = host.quiesce(&other).await;
    assert!(
        matches!(unfrozen, Err(QuiesceError::NotFrozen)),
        "another attempt over the same source is not the active freeze: {unfrozen:?}"
    );
    let elsewhere = scenario.replacement.wallet("wallet").quiesce(&freeze).await;
    assert!(
        matches!(elsewhere, Err(QuiesceError::NotSource)),
        "{elsewhere:?}"
    );
    let resident = host
        .activate()
        .await
        .expect_err("a resident frozen source is refused at admission");
    assert_eq!(blocked(&resident), AdmissionRefusal::Frozen(freeze.id()));

    let cold = scenario.host().wallet("cold");
    assert_eq!(changed(scenario.commit(&cold).await), 1);
    let retired = scenario
        .host()
        .family
        .entities()
        .retire_entity(&"cold".to_owned())
        .await;
    assert!(retired.is_ok(), "{retired:?}");
    let cold_freeze = scenario.freeze("cold", 1).await;
    let counts = Arc::clone(&scenario.host().counts);
    let scans = counts.scans.load(Ordering::Relaxed);
    let transfers = counts.transfers.load(Ordering::Relaxed);
    let image = cold
        .quiesce(&cold_freeze)
        .await
        .expect("a cold entity settles at once");
    assert_eq!(image.recovery, StreamVersion::new(1));
    assert_eq!(
        (
            counts.scans.load(Ordering::Relaxed),
            counts.transfers.load(Ordering::Relaxed)
        ),
        (scans, transfers),
        "quiescence neither hydrates nor claims a cold entity"
    );
    let still_cold = scenario
        .host()
        .family
        .entities()
        .retire_entity(&"cold".to_owned())
        .await;
    assert_eq!(still_cold, Err(EntityRetirementError::NotActive));
    let reactivated = cold
        .activate()
        .await
        .expect_err("a cold frozen source is refused at reserve");
    assert!(
        matches!(
            reserve_refusal(&reactivated),
            InMemoryAssignmentError::FrozenForOtherSuccessor(id) if *id == cold_freeze.id()
        ),
        "{reactivated:?}"
    );
    drop((host, cold));
    scenario.shut_down().await;
}

/// `C-07g`: a freeze whose source lease lapsed is refused before the barrier waits on a turn.
#[tokio::test]
async fn c07g_a_lapsed_source_is_refused_before_the_barrier() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past the source lease");

    let refused = timeout(SETTLE, host.quiesce(&freeze))
        .await
        .expect("the gate refuses without awaiting the barrier");
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Start(MigrationStartRefusal::Fence(
                FenceRefusal::Expired {
                    at: AuthorityTime(11)
                }
            )))
        ),
        "{refused:?}"
    );
    scenario.land(held).await;
    assert_eq!(changed(in_flight.await.expect("joined")), 2);
    drop(host);
    scenario.shut_down().await;
}

/// `C-07g`: a source lease that lapses while the barrier waits is refused by the authority's
/// record, through the attempt the gate began.
#[tokio::test]
async fn c07g_a_source_lapsing_behind_the_barrier_is_refused_by_the_record() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let quiescing = PlannedScenario::spawn_quiesce(&host, &freeze);
    sleep(SETTLE).await;
    assert!(!quiescing.is_finished(), "the barrier waits for the turn");
    let _lapsed = scenario
        .authority
        .advance_clock_by(TERM)
        .expect("advance past the source lease");
    scenario.land(held).await;
    assert_eq!(changed(in_flight.await.expect("joined")), 2);

    let refused = quiescing.await.expect("joined");
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Authority(MigrationPortError::Refused(
                MigrationRefusal::Fence(FenceRefusal::Expired {
                    at: AuthorityTime(11)
                })
            )))
        ),
        "{refused:?}"
    );
    let read = scenario.migration("wallet").await;
    assert_eq!(read.active, Some(MigrationStanding::Frozen(freeze)));
    drop(host);
    scenario.shut_down().await;
}

/// `C-07g`: an abort while the barrier waits reopens the gate, so the re-observed gate refuses
/// the quiescence before the record.
#[tokio::test]
async fn c07g_an_abort_behind_the_barrier_is_refused_by_the_reopened_gate() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let quiescing = PlannedScenario::spawn_quiesce(&host, &freeze);
    sleep(SETTLE).await;
    assert!(!quiescing.is_finished(), "the barrier waits for the turn");
    let abort = MigrationAuthorityPort::abort(&scenario.authority, &freeze)
        .await
        .expect("abort answers");
    assert_eq!(abort, AbortOutcome::Reopened);
    scenario.land(held).await;
    assert_eq!(changed(in_flight.await.expect("joined")), 2);

    let refused = quiescing.await.expect("joined");
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Quiescence(QuiescenceRefusal::Gate(
                MigrationGateRefusal::Open
            )))
        ),
        "{refused:?}"
    );
    let read = scenario.migration("wallet").await;
    assert_eq!(read.active, None);
    drop(host);
    scenario.shut_down().await;
}

/// `C-07g`: a lost fence acknowledgement leaves the barrier unsettled and the source frozen.
#[tokio::test]
async fn c07g_a_lost_fence_acknowledgement_leaves_the_source_frozen() {
    let mut scenario = PlannedScenario::boot_with(HostFence::Losing, HostWrites::Served);
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let freeze = scenario.freeze("wallet", 1).await;
    let unsettled = host.quiesce(&freeze).await;
    assert!(
        matches!(
            unsettled,
            Err(QuiesceError::Unsettled(
                BarrierPending::FenceAcknowledgement
            ))
        ),
        "{unsettled:?}"
    );
    let read = scenario.migration("wallet").await;
    assert_eq!(read.active, Some(MigrationStanding::Frozen(freeze)));
    assert_eq!(read.last, None);
    drop(host);
    scenario.shut_down().await;
}

/// A barrier during family shutdown is refused: shutdown empties the directory before its
/// fences settle, so an admitted turn may still be running.
#[tokio::test]
async fn a_barrier_during_family_shutdown_is_refused() {
    let mut scenario = PlannedScenario::boot();
    let host = scenario.host().wallet("wallet");
    assert_eq!(changed(scenario.commit(&host).await), 1);
    let in_flight = scenario.spawn(&host);
    let held = scenario.held().await;
    let freeze = scenario.freeze("wallet", 1).await;
    let entities = scenario.host().family.entities();
    let shutting_down = tokio::spawn(async move { entities.shutdown_for_test().await });
    sleep(SETTLE).await;
    assert!(!shutting_down.is_finished(), "shutdown waits for the turn");

    let refused = host.quiesce(&freeze).await;
    assert!(
        matches!(
            refused,
            Err(QuiesceError::Unsettled(BarrierPending::ShuttingDown))
        ),
        "{refused:?}"
    );
    let read = scenario.migration("wallet").await;
    assert_eq!(read.active, Some(MigrationStanding::Frozen(freeze)));

    scenario.land(held).await;
    assert_eq!(changed(in_flight.await.expect("joined")), 2);
    let shutdown = shutting_down.await.expect("joined");
    assert!(
        matches!(shutdown, EntityShutdown::Settled { .. }),
        "{shutdown:?}"
    );
    drop(host);
    let host = scenario.host.take().expect("HOST is running");
    let retired = host.family.retire(Instant::now() + DEADLINE).await;
    assert!(
        matches!(retired.shutdown(), EntityShutdown::AlreadyClaimed),
        "{:?}",
        retired.shutdown()
    );
    scenario.shut_down().await;
}

/// `C-07h`: an empty stream and a one-event stream each hand off end to end.
#[tokio::test]
async fn c07h_empty_and_single_event_streams_hand_off() {
    let mut scenario = PlannedScenario::boot();
    let empty = scenario.host().wallet("empty");
    let epoch: HostingEpoch = empty.activate().await.expect("an empty stream activates");
    assert_eq!(epoch.get().get(), 1);
    let single = scenario.host().wallet("single");
    assert_eq!(changed(scenario.commit(&single).await), 1);

    for (id, wallet, recovered) in [("empty", &empty, 0), ("single", &single, 1)] {
        let freeze = scenario.freeze(id, 1).await;
        let image = wallet.quiesce(&freeze).await.expect("quiescence records");
        assert_eq!(image.recovery, StreamVersion::new(recovered));
        let replacement = scenario.replacement.wallet(id);
        assert_eq!(
            u64::from(changed(
                replacement.handle::<Command, 0>(scenario.change()).await
            )),
            recovered + 1
        );
        let read = scenario.migration(id).await;
        assert_eq!(cut_over(&read).recovery, StreamVersion::new(recovered));
    }
    drop((empty, single));
    scenario.shut_down().await;
}

/// `C-07i`: an inflated recorded version refuses every command and activation of the adopted
/// writer as `Regressed`, while REPLACEMENT keeps holding the scope.
#[tokio::test]
async fn c07i_an_inflated_recovery_is_refused_as_regressed_without_a_wedge() {
    let mut scenario = PlannedScenario::boot();
    for id in ["commanded", "activated"] {
        let wallet = scenario.host().wallet(id);
        assert_eq!(changed(scenario.commit(&wallet).await), 1);
        let freeze = scenario.freeze(id, 1).await;
        let image = MigrationAuthorityPort::record_quiescence(
            &scenario.authority,
            &freeze,
            StreamVersion::new(6),
        )
        .await
        .expect("the port records the offered version");
        assert_eq!(image.recovery, StreamVersion::new(6));
    }

    let commanded = scenario.replacement.wallet("commanded");
    for _ in 0..2 {
        let refused = commanded
            .handle::<Command, 0>(scenario.change())
            .await
            .expect_err("the head is below the recorded version");
        assert_regressed(&refused, version(6), Some(Version::INITIAL));
    }
    let activated = scenario
        .replacement
        .wallet("activated")
        .activate()
        .await
        .expect_err("the head is below the recorded version");
    assert_regressed(&activated, version(6), Some(Version::INITIAL));

    for id in ["commanded", "activated"] {
        assert_eq!(scenario.claim(id).await.holder, scenario.replacement.holder);
        assert_eq!(scenario.events(id).await, 1);
    }
    scenario.shut_down().await;
}
