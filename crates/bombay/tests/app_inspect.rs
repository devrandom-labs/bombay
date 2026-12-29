//! `RunningApp::supervision_tree`: one point-in-time view of every started
//! registration and entity family, read while the application runs.

mod application_support;

use core::any::type_name;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
use std::sync::Arc;

use application_support::{ATTEMPT, answered, poll_once, retired, retired_after_recovery, within};
use bombay::MailboxCapacity;
use bombay::prelude::*;
use tokio::sync::Semaphore;

type Pending<'call, Value> = Pin<Box<dyn Future<Output = Result<Value, LocalCallError>> + 'call>>;

/// The default restart budget every supervisor reports.
const DEFAULT_MAX_RESTARTS: u32 = 3;
const DEFAULT_WINDOW: Duration = Duration::from_secs(5);

/// Read snapshots until `settled` accepts one, failing after the step limit.
///
/// A supervisor records what it published after the turn that published it,
/// so a counter can trail the call that caused it.
async fn eventually(
    app: &RunningApp,
    settled: impl Fn(&SupervisionTreeSnapshot) -> bool,
) -> SupervisionTreeSnapshot {
    within(async {
        loop {
            let snapshot = app.supervision_tree();
            if settled(&snapshot) {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// The one node reported for registered type `A`.
fn node<A>(snapshot: &SupervisionTreeSnapshot) -> &ActorNodeSnapshot {
    let name = type_name::<A>();
    let mut reported = snapshot.nodes.iter().filter(|node| node.name == name);
    let node = reported.next().expect("the registration is reported");
    assert!(reported.next().is_none(), "{name} is reported once");
    node
}

/// The one node of `kind`.
fn node_of_kind<'tree>(
    snapshot: &'tree SupervisionTreeSnapshot,
    kind: &ActorNodeKind,
) -> &'tree ActorNodeSnapshot {
    let mut reported = snapshot.nodes.iter().filter(|node| &node.kind == kind);
    let node = reported.next().expect("the kind is reported");
    assert!(reported.next().is_none(), "{kind:?} is reported once");
    node
}

/// An actor that holds each call until the test admits it.
#[derive(Clone)]
struct Held {
    gate: Arc<Semaphore>,
    /// One permit for each call that began to await the gate.
    entered: Arc<Semaphore>,
}

#[bombay::actor]
impl Held {
    async fn hold(&self) -> u64 {
        self.entered.add_permits(1);
        self.gate
            .acquire()
            .await
            .expect("the gate stays open for the test")
            .forget();
        7
    }
}

#[tokio::test]
async fn inspect_reads_the_live_mailbox_of_an_actor_blocked_in_its_turn() {
    let gate = Arc::new(Semaphore::new(0));
    let entered = Arc::new(Semaphore::new(0));
    let capacity = MailboxCapacity::new(8).expect("eight is a valid capacity");
    let mut app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .expect("the application starts");
    let actor = app
        .actor(Held {
            gate: Arc::clone(&gate),
            entered: Arc::clone(&entered),
        })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");

    let idle = app.supervision_tree();
    assert_eq!(idle.stop_state, ApplicationStopState::Active);
    let reported = node::<Held>(&idle);
    assert_eq!(reported.kind, ActorNodeKind::Singleton);
    assert_eq!(reported.status, ActorNodeStatus::Running);
    assert_eq!(
        reported.mailbox,
        Some(MailboxSnapshot {
            depth: 0,
            capacity: 8,
            messages_processed: 0,
        })
    );

    // The first call is read and holds the actor inside its async turn.
    let mut running: Pending<'_, u64> = Box::pin(actor.hold());
    let polled = poll_once(&mut running).await;
    assert!(polled.is_pending());
    within(entered.acquire())
        .await
        .expect("the actor reports the call it began")
        .forget();
    // Three more calls are admitted and wait unread behind it.
    let mut waiting: Vec<Pending<'_, u64>> = Vec::new();
    for _call in 0..3 {
        let mut call: Pending<'_, u64> = Box::pin(actor.hold());
        let polled = poll_once(&mut call).await;
        assert!(polled.is_pending());
        waiting.push(call);
    }

    let blocked = app.supervision_tree();
    assert_eq!(
        node::<Held>(&blocked).mailbox,
        Some(MailboxSnapshot {
            depth: 3,
            capacity: 8,
            messages_processed: 1,
        })
    );

    gate.add_permits(4);
    assert_eq!(within(running).await.ok(), Some(7));
    for call in waiting {
        assert_eq!(within(call).await.ok(), Some(7));
    }
    let drained = app.supervision_tree();
    assert_eq!(
        node::<Held>(&drained).mailbox,
        Some(MailboxSnapshot {
            depth: 0,
            capacity: 8,
            messages_processed: 4,
        })
    );
    within(app.shutdown())
        .await
        .expect("the application retires");
}

/// An actor that panics on request.
#[derive(Clone)]
struct Fragile<const SLOT: u8 = 0> {
    value: u64,
}

#[bombay::actor]
impl<const SLOT: u8> Fragile<SLOT> {
    const fn value(&self) -> u64 {
        self.value
    }

    fn fail(&mut self) -> u64 {
        panic!("fragile actor {SLOT} fails on request");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_counts_a_supervised_actors_restart_and_failure() {
    let mut app = App::begin().open().await.expect("the application starts");
    let actor = app
        .actor(Fragile::<0> { value: 5 }.supervise())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fresh = app.supervision_tree();
    let reported = node::<Fragile>(&fresh);
    assert_eq!(
        reported.kind,
        ActorNodeKind::Supervised {
            max_restarts: DEFAULT_MAX_RESTARTS,
            window: DEFAULT_WINDOW,
        }
    );
    assert_eq!(reported.restarts, 0);
    assert_eq!(reported.failures, 0);

    let failed_call = actor.fail().await;
    assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| actor.value()).await, 5);

    let recovered = eventually(&app, |tree| node::<Fragile>(tree).restarts == 1).await;
    let reported = node::<Fragile>(&recovered);
    assert_eq!(reported.failures, 1);
    assert_eq!(reported.status, ActorNodeStatus::Running);
    assert_eq!(reported.members, []);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_counts_each_group_members_restarts_and_failures() {
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .actor(Fragile::<0> { value: 1 })
                .actor(Fragile::<1> { value: 2 }),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fragile = group.actor::<Fragile<1>, _>();

    let fresh = app.supervision_tree();
    let [group] = fresh.nodes.as_slice() else {
        panic!("a group is one node: {fresh:?}");
    };
    assert_eq!(
        group.kind,
        ActorNodeKind::SupervisorGroup {
            strategy: SupervisionStrategy::OneForOne,
            max_restarts: DEFAULT_MAX_RESTARTS,
            window: DEFAULT_WINDOW,
        }
    );
    let [steady_member, fragile_member] = group.members.as_slice() else {
        panic!("the group reports both members: {group:?}");
    };
    assert_eq!(steady_member.role_index, 0);
    assert_eq!(steady_member.name, type_name::<Fragile<0>>());
    assert_eq!(fragile_member.role_index, 1);
    assert_eq!(fragile_member.name, type_name::<Fragile<1>>());
    // Every member is reached at its own stable address.
    assert_ne!(steady_member.address, fragile_member.address);
    assert_ne!(steady_member.address, group.address);
    assert_ne!(fragile_member.address, group.address);
    for member in &group.members {
        assert_eq!(member.status, ActorNodeStatus::Running);
        assert_eq!(member.restarts, 0);
        assert_eq!(member.failures, 0);
        assert_eq!(
            member.proxy_mailbox.map(|mailbox| mailbox.depth),
            Some(0),
            "a member's stable proxy admits calls"
        );
    }

    let failed_call = fragile.fail().await;
    assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| fragile.value()).await, 2);

    let recovered = eventually(&app, |tree| {
        tree.nodes
            .iter()
            .any(|node| node.members.iter().any(|member| member.restarts == 1))
    })
    .await;
    let [group] = recovered.nodes.as_slice() else {
        panic!("a group is one node: {recovered:?}");
    };
    let [steady_member, fragile_member] = group.members.as_slice() else {
        panic!("the group reports both members: {group:?}");
    };
    assert_eq!(fragile_member.restarts, 1);
    assert_eq!(fragile_member.failures, 1);
    assert_eq!(fragile_member.status, ActorNodeStatus::Running);
    // The member that never stopped published nothing.
    assert_eq!(steady_member.restarts, 0);
    assert_eq!(steady_member.failures, 0);
    assert_eq!(steady_member.unavailable_rejections, 0);
    // The supervisor's own counts cover every member.
    assert_eq!(group.restarts, 1);
    assert_eq!(group.failures, 1);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_counts_a_pools_restarted_worker() {
    let mut app = App::begin().open().await.expect("the application starts");
    let pool = app
        .actor(Fragile::<0> { value: 9 }.workers(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fresh = app.supervision_tree();
    assert_eq!(
        node::<Fragile>(&fresh).kind,
        ActorNodeKind::Pool {
            workers: 1,
            backlog: MailboxCapacity::default().get(),
        }
    );
    assert_eq!(node::<Fragile>(&fresh).restarts, 0);
    // The actor that settles the pool's refused and returned calls is its
    // own root.
    assert_eq!(
        node_of_kind(&fresh, &ActorNodeKind::OutcomeSettler).status,
        ActorNodeStatus::Running
    );

    let failed_pool = pool.fail().await;
    assert!(matches!(failed_pool, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| pool.value()).await, 9);

    let recovered = eventually(&app, |tree| node::<Fragile>(tree).restarts == 1).await;
    // The pool recovered the worker's role instead of giving it up.
    assert_eq!(node::<Fragile>(&recovered).failures, 0);
    retired_after_recovery(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_counts_a_keyed_pools_restarted_worker() {
    let mut app = App::begin().open().await.expect("the application starts");
    let fragile = app
        .actor(Fragile::<0> { value: 4 }.keyed_workers::<u8>(1))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let role: ActorRef<Fragile> = fragile.for_key(3_u8);
    let fresh = app.supervision_tree();
    let ActorNodeKind::KeyedPool { workers, .. } = node::<Fragile>(&fresh).kind else {
        panic!("a keyed pool is reported as one: {fresh:?}");
    };
    assert_eq!(workers, 1);
    assert_eq!(node::<Fragile>(&fresh).restarts, 0);

    let failed_role = role.fail().await;
    assert!(matches!(failed_role, Err(LocalCallError::Unanswered)));
    assert_eq!(answered(|| role.value()).await, 4);

    let recovered = eventually(&app, |tree| node::<Fragile>(tree).restarts == 1).await;
    assert_eq!(node::<Fragile>(&recovered).failures, 0);
    retired_after_recovery(app).await;
}

/// A pooled actor that counts the calls it serves.
#[derive(Clone)]
struct Lane {
    served: u64,
}

#[bombay::actor]
impl Lane {
    const fn serve(&mut self) -> u64 {
        self.served += 1;
        self.served
    }
}

#[tokio::test]
async fn inspect_counts_the_calls_a_shedding_pool_refuses() {
    let smallest = MailboxCapacity::new(1).expect("the smallest mailbox is valid");
    let mut app = App::begin()
        .mailbox_capacity(smallest)
        .open()
        .await
        .expect("the application starts");
    let pool = app
        .actor(Lane { served: 0 }.workers(1).backlog(0).shed_on_full())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    // Call until the pool admits one, proving its worker serves.
    within(async {
        while pool.serve().await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let before = node::<Lane>(&app.supervision_tree()).pool_rejected;

    // Nothing yields here, so the pool reads none of these submissions: the
    // two slots of the smallest mailbox fill and the third call is shed.
    let mut first: Pending<'_, u64> = Box::pin(pool.serve());
    let mut second: Pending<'_, u64> = Box::pin(pool.serve());
    let mut third: Pending<'_, u64> = Box::pin(pool.serve());
    let polled = poll_once(&mut first).await;
    assert!(polled.is_pending());
    let polled = poll_once(&mut second).await;
    assert!(polled.is_pending());
    let Poll::Ready(Err(shed)) = poll_once(&mut third).await else {
        panic!("a full mailbox sheds the call at once");
    };
    assert!(matches!(shed, LocalCallError::Full), "got {shed:?}");
    // The full mailbox refused one call before the pool read any.
    assert_eq!(
        node::<Lane>(&app.supervision_tree()).pool_rejected,
        before + 1
    );

    let served = within(first).await;
    assert!(served.is_ok(), "the first call is served: {served:?}");
    // No backlog: the pool's queue refused the second call.
    let refused = within(second).await.expect_err("the pool has no backlog");
    assert!(refused.is_overloaded(), "got {refused:?}");
    let settled = app.supervision_tree();
    assert_eq!(node::<Lane>(&settled).pool_rejected, before + 2);
    assert_eq!(node::<Lane>(&settled).pool_returned, 0);
    within(app.shutdown())
        .await
        .expect("the application retires");
}

/// A child started and stopped by key while the application runs.
#[derive(Clone)]
struct Step {
    factor: u64,
}

#[bombay::actor]
impl Step {
    const fn scale(&self, input: u64) -> u64 {
        input * self.factor
    }
}

#[tokio::test]
async fn inspect_counts_the_children_a_dynamic_supervisor_runs() {
    let mut app = App::begin().open().await.expect("the application starts");
    let supervisor = app
        .dynamic_supervisor::<Step, String>(DynamicSupervisorPolicy::standard())
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let empty = app.supervision_tree();
    assert_eq!(
        node_of_kind(&empty, &ActorNodeKind::DynamicSupervisor).active_children,
        0
    );

    for (key, factor) in [("first", 2), ("second", 3)] {
        let started = within(supervisor.start_ready(key.to_owned(), Step { factor }))
            .await
            .expect("the child starts ready");
        assert_eq!(within(started.actor.scale(5)).await.ok(), Some(5 * factor));
    }
    let running = eventually(&app, |tree| {
        node_of_kind(tree, &ActorNodeKind::DynamicSupervisor).active_children == 2
    })
    .await;
    assert_eq!(
        node_of_kind(&running, &ActorNodeKind::DynamicSupervisor).status,
        ActorNodeStatus::Running
    );

    let stopped = within(supervisor.stop("first".to_owned()))
        .await
        .expect("the child stops");
    assert_eq!(stopped, "first");
    eventually(&app, |tree| {
        node_of_kind(tree, &ActorNodeKind::DynamicSupervisor).active_children == 1
    })
    .await;
    within(app.shutdown())
        .await
        .expect("the application retires");
}

/// An actor activated by key on its first call.
#[derive(Default)]
struct Session {
    total: u64,
}

#[bombay::actor]
impl Session {
    const fn add(&mut self, delta: u64) -> u64 {
        self.total += delta;
        self.total
    }
}

#[tokio::test]
async fn inspect_counts_the_residents_of_a_virtual_actor_family() {
    let mut app = App::begin().open().await.expect("the application starts");
    let sessions = app
        .actor(VirtualActorsSpec::<Session, String>::new(
            VirtualActorPolicy::standard(),
        ))
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let empty = app.supervision_tree();
    let [family] = empty.families.as_slice() else {
        panic!("one family is reported: {empty:?}");
    };
    assert_eq!(family.name, type_name::<Session>());
    assert_eq!(family.kind, EntityFamilyKind::VirtualActors);
    assert_eq!(family.active_residents, 0);
    assert_eq!(family.activations, 0);

    let left_added = within(sessions.for_key("left").add(1)).await.ok();
    let right_added = within(sessions.for_key("right").add(2)).await.ok();
    assert_eq!(left_added, Some(1));
    assert_eq!(right_added, Some(2));
    let active = app.supervision_tree();
    let [family] = active.families.as_slice() else {
        panic!("one family is reported: {active:?}");
    };
    assert_eq!(family.active_residents, 2);
    assert_eq!(family.activations, 2);
    assert_eq!(family.hydration_failures, 0);
    assert_eq!(family.launch_failures, 0);
    assert_eq!(family.capacity_refusals, 0);
    within(app.shutdown())
        .await
        .expect("the application retires");
}

#[cfg(feature = "durable")]
mod durable {
    use core::any::type_name;
    use core::convert::Infallible;

    use bombay::prelude::*;
    use bombay_durable_drivers::memory::InMemoryStore;
    use mnesis::{AggregateState, DomainEvent, Events, Handle};
    use serde::{Deserialize, Serialize};

    use super::application_support::within;

    #[derive(Debug, Deserialize, Serialize, DomainEvent)]
    enum LedgerEvent {
        Credited(u64),
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct LedgerTotal(u64);

    impl AggregateState for LedgerTotal {
        type Event = LedgerEvent;

        fn initial() -> Self {
            Self(0)
        }

        fn apply(self, event: &LedgerEvent) -> Self {
            match event {
                LedgerEvent::Credited(delta) => Self(self.0 + *delta),
            }
        }
    }

    #[mnesis::aggregate(state = LedgerTotal, error = Infallible, id = String)]
    struct Ledger;

    struct Credit(u64);

    impl Handle<Credit, 1> for Ledger {
        fn handle(
            _state: &LedgerTotal,
            command: Credit,
        ) -> Result<Option<Events<LedgerEvent, 1>>, Infallible> {
            Ok(Some(Events::new(LedgerEvent::Credited(command.0))))
        }
    }

    #[tokio::test]
    async fn inspect_counts_the_residents_of_a_hosted_aggregate_family() {
        let mut app = App::begin()
            .store(InMemoryStore::new())
            .open()
            .await
            .expect("the application starts");
        let ledgers = app.entity(Ledger).await.expect("the application starts");
        let app = app.ready().await.expect("the application starts");
        for account in ["first", "second", "third"] {
            let credited = within(ledgers.get(account).handle(Credit(40))).await;
            assert!(credited.is_ok(), "the aggregate decides: {credited:?}");
        }

        let active = app.supervision_tree();
        let [family] = active.families.as_slice() else {
            panic!("one family is reported: {active:?}");
        };
        assert_eq!(family.name, type_name::<Ledger>());
        assert_eq!(family.kind, EntityFamilyKind::DurableAggregate);
        assert_eq!(family.active_residents, 3);
        assert_eq!(family.activations, 3);
        within(app.shutdown())
            .await
            .expect("the application retires");
    }
}

#[tokio::test]
async fn inspect_reports_a_requested_stop_through_every_application_handle() {
    let mut prepared = App::begin().open().await.expect("the application opens");
    prepared
        .supervisor(SupervisorGroup::rest_for_one().actor(Fragile::<0> { value: 1 }))
        .await
        .expect("the group starts unexposed");
    prepared
        .actor(Fragile::<1> { value: 2 }.every(Duration::from_secs(3600), |_fragile| {}))
        .await
        .expect("the periodic actor starts unexposed");
    let unexposed = prepared.supervision_tree();
    assert_eq!(unexposed.stop_state, ApplicationStopState::Active);
    // Registrations are reported in start order.
    let [group, periodic] = unexposed.nodes.as_slice() else {
        panic!("both registrations are reported: {unexposed:?}");
    };
    assert_eq!(
        group.kind,
        ActorNodeKind::SupervisorGroup {
            strategy: SupervisionStrategy::RestForOne,
            max_restarts: DEFAULT_MAX_RESTARTS,
            window: DEFAULT_WINDOW,
        }
    );
    assert_eq!(
        periodic.kind,
        ActorNodeKind::Periodic {
            interval: Duration::from_secs(3600),
            max_restarts: DEFAULT_MAX_RESTARTS,
            window: DEFAULT_WINDOW,
        }
    );
    assert_eq!(periodic.name, type_name::<Fragile<1>>());

    prepared.stop_handle().stop();
    within(prepared.shutdown_signal().wait()).await;
    assert_eq!(
        prepared.supervision_tree().stop_state,
        ApplicationStopState::StopRequested
    );
    within(prepared.shutdown())
        .await
        .expect("the unexposed application retires");

    let mut app = App::begin().open().await.expect("the application starts");
    app.actor(Fragile::<0> { value: 1 })
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    assert_eq!(
        app.supervision_tree().stop_state,
        ApplicationStopState::Active
    );
    app.stop_handle().stop();
    within(app.stopped()).await;
    let requested = app.supervision_tree();
    assert_eq!(requested.stop_state, ApplicationStopState::StopRequested);
    // A requested stop retires nothing: the owner still shuts the app down.
    assert_eq!(node::<Fragile>(&requested).status, ActorNodeStatus::Running);

    assert_eq!(app.supervision_tree(), requested);
    within(app.shutdown())
        .await
        .expect("the application retires");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_reports_a_group_that_stopped_at_its_restart_limit() {
    let one_restart = NonZeroUsize::new(1).expect("one is not zero");
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .restart_limit(one_restart, Duration::from_secs(60))
                .actor(Fragile::<0> { value: 1 })
                .actor(Fragile::<1> { value: 2 }),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fragile = group.actor::<Fragile<1>, _>();
    let stopped = app.stopped();
    tokio::pin!(stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                attempt = tokio::time::timeout(ATTEMPT, fragile.fail()) => {
                    assert!(!matches!(attempt, Ok(Ok(_))), "no run answers");
                }
            }
        }
    })
    .await;

    let given_up = app.supervision_tree();
    let [group] = given_up.nodes.as_slice() else {
        panic!("a group is one node: {given_up:?}");
    };
    assert_eq!(group.status, ActorNodeStatus::StoppedFailed);
    assert_eq!(group.mailbox, None);
    assert_eq!(group.restarts, 1);
    // Both the recovered failure and the failure that exhausted the limit are counted.
    assert_eq!(group.failures, 2);
    let [steady_member, fragile_member] = group.members.as_slice() else {
        panic!("both group members are reported: {group:?}");
    };
    assert_eq!(steady_member.status, ActorNodeStatus::StoppedNormal);
    assert_eq!(steady_member.failures, 0);
    assert_eq!(fragile_member.status, ActorNodeStatus::StoppedFailed);
    assert_eq!(fragile_member.restarts, 1);
    assert_eq!(fragile_member.failures, 2);
    let report = retired(app).await;
    assert_eq!(report.actors().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_reports_a_supervised_actor_that_stopped_at_its_restart_limit() {
    let mut app = App::begin().open().await.expect("the application starts");
    let fragile = app
        .actor(
            Fragile::<0> { value: 1 }
                .supervise()
                .restart_limit(1, Duration::from_secs(60)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let stopped = app.stopped();
    tokio::pin!(stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                attempt = tokio::time::timeout(ATTEMPT, fragile.fail()) => {
                    assert!(!matches!(attempt, Ok(Ok(_))), "no run answers");
                }
            }
        }
    })
    .await;

    let given_up = app.supervision_tree();
    let reported = node::<Fragile>(&given_up);
    assert_eq!(reported.status, ActorNodeStatus::StoppedFailed);
    assert_eq!(reported.mailbox, None);
    assert_eq!(reported.restarts, 1);
    assert_eq!(reported.failures, 2);
    let report = retired(app).await;
    assert_eq!(report.actors().len(), 1);
}
