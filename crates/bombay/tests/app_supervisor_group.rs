//! `SupervisorGroup`: several actors restarted together under one strategy,
//! each reached through its own `ActorRef` that stays valid across restarts.

mod application_support;

use core::any::type_name;
use core::future::Future;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::sync::Arc;

use application_support::{
    ATTEMPT, answered, retired, retired_after_recovery, retired_clean, within,
};
use bombay::prelude::*;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::timeout;

/// How many times a group built each of its three members.
#[derive(Default)]
struct Builds {
    members: [Arc<AtomicU64>; 3],
}

impl Builds {
    /// The counter a member's recipe raises each time it builds `slot`.
    fn counter(&self, slot: usize) -> Arc<AtomicU64> {
        Arc::clone(&self.members[slot])
    }

    /// A factory that counts each `fresh` member it builds for `slot`.
    fn counting<Member>(
        &self,
        slot: usize,
        fresh: impl Fn() -> Member + Send + Sync + 'static,
    ) -> impl Fn() -> Member + Send + Sync + 'static {
        let built = self.counter(slot);
        move || {
            built.fetch_add(1, Ordering::AcqRel);
            fresh()
        }
    }

    fn read(&self) -> [u64; 3] {
        [0, 1, 2].map(|slot| self.members[slot].load(Ordering::Acquire))
    }

    /// Wait until every member was built as often as `expected` says.
    async fn reach(&self, expected: [u64; 3]) {
        within(async {
            while self.read() != expected {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

/// Retry `call` until the member answers with its sibling's answer.
async fn relayed<T, F, Call>(mut call: Call) -> T
where
    F: Future<Output = Result<Option<T>, LocalCallError>>,
    Call: FnMut() -> F,
{
    within(async {
        loop {
            if let Ok(Ok(Some(value))) = timeout(ATTEMPT, call()).await {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

/// A member that counts its calls and panics on request.
#[derive(Clone)]
struct Member<const SLOT: u8> {
    count: u64,
}

#[bombay::actor]
impl<const SLOT: u8> Member<SLOT> {
    const fn record(&mut self) -> u64 {
        self.count += 1;
        self.count
    }

    const fn count(&self) -> u64 {
        self.count
    }

    fn fail(&mut self) -> u64 {
        panic!("member {SLOT} fails on request");
    }
}

const fn member<const SLOT: u8>() -> Member<SLOT> {
    Member { count: 0 }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_for_one_replaces_only_the_member_that_stopped() {
    let builds = Builds::default();
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .actor_factory(builds.counting(0, member::<0>))
                .actor_factory(builds.counting(1, member::<1>))
                .actor_factory(builds.counting(2, member::<2>)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let first = group.actor::<Member<0>, _>();
    let second = group.actor::<Member<1>, _>();
    let third = group.actor::<Member<2>, _>();
    assert_eq!(builds.read(), [1, 1, 1]);
    let first_recorded = first.record().await.ok();
    let second_recorded = second.record().await.ok();
    let third_recorded = third.record().await.ok();
    assert_eq!(first_recorded, Some(1));
    assert_eq!(second_recorded, Some(1));
    assert_eq!(third_recorded, Some(1));

    let failed_call = second.fail().await;
    assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
    builds.reach([1, 2, 1]).await;

    // The same reference reaches the replacement, which starts fresh.
    assert_eq!(answered(|| second.count()).await, 0);
    assert_eq!(first.count().await.ok(), Some(1));
    assert_eq!(third.count().await.ok(), Some(1));
    assert_eq!(builds.read(), [1, 2, 1]);
    retired_after_recovery(app).await;
}

/// A member that hits its sibling `Echo`, which hits it back.
#[derive(Clone)]
struct Ping {
    echo: ActorRef<Echo>,
    hits: u64,
}

#[bombay::actor]
impl Ping {
    const fn hit(&mut self) -> u64 {
        self.hits += 1;
        self.hits
    }

    fn fail(&mut self) -> u64 {
        panic!("ping fails on request");
    }

    /// The sibling's answer, or `None` while it has no ready worker.
    async fn hit_echo(&self) -> Option<u64> {
        self.echo.hit().await.ok()
    }
}

#[derive(Clone)]
struct Echo {
    ping: ActorRef<Ping>,
    hits: u64,
}

#[bombay::actor]
impl Echo {
    const fn hit(&mut self) -> u64 {
        self.hits += 1;
        self.hits
    }

    /// The sibling's answer, or `None` while it has no ready worker.
    async fn hit_ping(&self) -> Option<u64> {
        self.ping.hit().await.ok()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_for_all_replaces_every_member_and_mutual_sibling_refs_stay_live() {
    let builds = Builds::default();
    let (ping_built, echo_built) = (builds.counter(0), builds.counter(1));
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_all()
                // `Ping` names `Echo`, which is declared after it.
                .actor_with(move |group| {
                    ping_built.fetch_add(1, Ordering::AcqRel);
                    Ping {
                        echo: group.actor::<Echo, _>(),
                        hits: 0,
                    }
                })
                .actor_with(move |group| {
                    echo_built.fetch_add(1, Ordering::AcqRel);
                    Echo {
                        ping: group.actor::<Ping, _>(),
                        hits: 0,
                    }
                }),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let ping = group.actor::<Ping, _>();
    let echo = group.actor::<Echo, _>();
    let first_echo = ping.hit_echo().await.ok();
    let second_echo = ping.hit_echo().await.ok();
    let first_ping = echo.hit_ping().await.ok();
    assert_eq!(first_echo, Some(Some(1)));
    assert_eq!(second_echo, Some(Some(2)));
    assert_eq!(first_ping, Some(Some(1)));

    let failed_ping = ping.fail().await;
    assert!(matches!(failed_ping, Err(LocalCallError::Unanswered)));
    builds.reach([2, 2, 0]).await;

    // Both replacements start fresh and still reach each other.
    let recovered_echo = relayed(|| ping.hit_echo()).await;
    let recovered_ping = relayed(|| echo.hit_ping()).await;
    assert_eq!(recovered_echo, 1);
    assert_eq!(recovered_ping, 1);
    assert_eq!(builds.read(), [2, 2, 0]);
    retired_after_recovery(app).await;
}

/// A member that records onto the member declared before it.
#[derive(Clone)]
struct Middle {
    first: ActorRef<Member<0>>,
    count: u64,
}

#[bombay::actor]
impl Middle {
    const fn record(&mut self) -> u64 {
        self.count += 1;
        self.count
    }

    const fn count(&self) -> u64 {
        self.count
    }

    fn fail(&mut self) -> u64 {
        panic!("the middle member fails on request");
    }

    /// The first member's answer, or `None` while it has no ready worker.
    async fn record_first(&self) -> Option<u64> {
        self.first.record().await.ok()
    }
}

/// A member that records onto the member declared before it.
#[derive(Clone)]
struct Last {
    middle: ActorRef<Middle>,
    count: u64,
}

#[bombay::actor]
impl Last {
    const fn record(&mut self) -> u64 {
        self.count += 1;
        self.count
    }

    const fn count(&self) -> u64 {
        self.count
    }

    /// The middle member's answer, or `None` while it has no ready worker.
    async fn record_middle(&self) -> Option<u64> {
        self.middle.record().await.ok()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_for_one_keeps_earlier_members_and_replaces_the_member_and_the_rest() {
    let builds = Builds::default();
    let (middle_built, last_built) = (builds.counter(1), builds.counter(2));
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::rest_for_one()
                .actor_factory(builds.counting(0, member::<0>))
                .actor_with(move |group| {
                    middle_built.fetch_add(1, Ordering::AcqRel);
                    Middle {
                        first: group.actor::<Member<0>, _>(),
                        count: 0,
                    }
                })
                .actor_with(move |group| {
                    last_built.fetch_add(1, Ordering::AcqRel);
                    Last {
                        middle: group.actor::<Middle, _>(),
                        count: 0,
                    }
                }),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let first = group.actor::<Member<0>, _>();
    let middle = group.actor::<Middle, _>();
    let last = group.actor::<Last, _>();
    let first_recorded = first.record().await.ok();
    let middle_recorded = middle.record().await.ok();
    let last_recorded = last.record().await.ok();
    assert_eq!(first_recorded, Some(1));
    assert_eq!(middle_recorded, Some(1));
    assert_eq!(last_recorded, Some(1));

    let failed_middle = middle.fail().await;
    assert!(matches!(failed_middle, Err(LocalCallError::Unanswered)));
    builds.reach([1, 2, 2]).await;

    // The member declared before the failure was never rebuilt and kept its
    // state; the failed member and the one after it start fresh.
    assert_eq!(first.count().await.ok(), Some(1));
    assert_eq!(answered(|| middle.count()).await, 0);
    assert_eq!(answered(|| last.count()).await, 0);
    // Each replacement's reference reaches the live member before it.
    let middle_after = relayed(|| last.record_middle()).await;
    let first_after = relayed(|| middle.record_first()).await;
    assert_eq!(middle_after, 1);
    assert_eq!(first_after, 2);
    assert_eq!(builds.read(), [1, 2, 2]);
    retired_after_recovery(app).await;
}

/// A periodic member that reports each tick.
#[derive(Clone)]
struct Beat<const SLOT: u8> {
    ticks: u64,
    beats: Sender<u64>,
}

#[bombay::actor]
impl<const SLOT: u8> Beat<SLOT> {
    const fn ticks(&self) -> u64 {
        self.ticks
    }

    fn fail(&mut self) -> u64 {
        panic!("beat {SLOT} fails on request");
    }
}

impl<const SLOT: u8> Beat<SLOT> {
    fn beat(&mut self) -> Answer {
        self.ticks += 1;
        self.beats
            .try_send(self.ticks)
            .expect("the test observes every beat");
        Answer::deferred()
    }
}

const BEAT: Duration = Duration::from_millis(5);

/// More beats than any test observes before it retires.
const OBSERVED: usize = 4096;

fn beat<const SLOT: u8>() -> (Beat<SLOT>, Receiver<u64>) {
    let (beats, received) = channel(OBSERVED);
    (Beat { ticks: 0, beats }, received)
}

async fn next_beats(received: &mut Receiver<u64>, count: usize) -> Vec<u64> {
    let mut beats = Vec::with_capacity(count);
    while beats.len() < count {
        beats.push(within(received.recv()).await.expect("the member beats"));
    }
    beats
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_members_tick_independently_and_one_restart_leaves_the_other_ticking() {
    let (steady, mut steady_beats) = beat::<0>();
    let (fragile, mut fragile_beats) = beat::<1>();
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .actor(steady.every(BEAT, Beat::<0>::beat))
                .actor(fragile.every(BEAT, Beat::<1>::beat)),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let steady = group.actor::<Beat<0>, _>();
    let fragile = group.actor::<Beat<1>, _>();

    // Each member's own timer counts its own beats from one.
    assert_eq!(next_beats(&mut steady_beats, 3).await, [1, 2, 3]);
    assert_eq!(next_beats(&mut fragile_beats, 3).await, [1, 2, 3]);

    let failed_beat = fragile.fail().await;
    assert!(matches!(failed_beat, Err(LocalCallError::Unanswered)));
    // The replacement's timer starts over from its first beat.
    let restarted = within(async {
        loop {
            let beat = fragile_beats.recv().await.expect("the member beats");
            if beat == 1 {
                break beat;
            }
        }
    })
    .await;
    assert_eq!(restarted, 1);
    assert_eq!(next_beats(&mut fragile_beats, 2).await, [2, 3]);

    // The other member was never restarted: its beats never start over.
    let before = steady.ticks().await.expect("the steady member answers");
    let mut steady_seen = Vec::new();
    while let Ok(beat) = steady_beats.try_recv() {
        steady_seen.push(beat);
    }
    steady_seen.extend(next_beats(&mut steady_beats, 2).await);
    assert!(
        steady_seen.windows(2).all(|pair| pair[0] + 1 == pair[1]),
        "the steady member's beats stay consecutive: {steady_seen:?}"
    );
    assert!(before >= 3, "the steady member kept its ticks: {before}");
    retired_after_recovery(app).await;
}

#[tokio::test]
async fn a_group_that_repeats_an_actor_type_is_refused_before_anything_starts() {
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .actor(member::<0>())
                .actor(member::<1>())
                .actor(member::<0>()),
        )
        .await
        .expect_err("a repeated member is refused");
    let StartupError::DuplicateActor { actor, started } = refused else {
        panic!("expected a duplicate actor, got {refused:?}");
    };
    assert_eq!(actor, type_name::<Member<0>>());
    assert_eq!(started.actors().len(), 0);
}

#[tokio::test]
async fn a_group_member_that_repeats_a_registered_actor_is_refused_in_either_order() {
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(member::<1>())
        .await
        .expect("the earlier registrations start");
    let after = app
        .supervisor(
            SupervisorGroup::one_for_all()
                .actor(member::<0>())
                .actor(member::<1>()),
        )
        .await
        .expect_err("a member repeating an earlier actor is refused");
    let StartupError::DuplicateActor { actor, started } = after else {
        panic!("expected a duplicate actor, got {after:?}");
    };
    assert_eq!(actor, type_name::<Member<1>>());
    assert_eq!(started.actors().len(), 1);

    let mut app = App::begin().open().await.expect("the application opens");
    app.supervisor(
        SupervisorGroup::one_for_all()
            .actor(member::<0>())
            .actor(member::<1>()),
    )
    .await
    .expect("the earlier registrations start");
    let before = app
        .actor(member::<0>())
        .await
        .expect_err("an actor repeating an earlier member is refused");
    let StartupError::DuplicateActor { actor, started } = before else {
        panic!("expected a duplicate actor, got {before:?}");
    };
    assert_eq!(actor, type_name::<Member<0>>());
    assert_eq!(started.actors().len(), 1);
}

/// A member that counts each run that fails.
#[derive(Clone)]
struct Fragile {
    failed: Arc<AtomicU64>,
}

#[bombay::actor]
impl Fragile {
    fn fail(&mut self) -> u64 {
        self.failed.fetch_add(1, Ordering::AcqRel);
        panic!("the fragile member fails on request");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_group_stops_the_app_once_its_restart_limit_is_exceeded() {
    let builds = Builds::default();
    let failed = Arc::new(AtomicU64::new(0));
    let one_restart = NonZeroUsize::new(1).expect("one is not zero");
    let mut app = App::begin().open().await.expect("the application starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .restart_limit(one_restart, Duration::from_secs(60))
                .actor_factory(builds.counting(0, member::<0>))
                .actor(Fragile {
                    failed: Arc::clone(&failed),
                }),
        )
        .await
        .expect("the application starts");
    let app = app.ready().await.expect("the application starts");
    let fragile = group.actor::<Fragile, _>();

    let stopped = app.stopped();
    tokio::pin!(stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                attempt = timeout(ATTEMPT, fragile.fail()) => {
                    assert!(!matches!(attempt, Ok(Ok(_))), "no run answers");
                }
            }
        }
    })
    .await;

    // The member and its one allowed replacement each ran and failed; the
    // other member was never rebuilt.
    assert_eq!(failed.load(Ordering::Acquire), 2);
    assert_eq!(builds.read(), [1, 0, 0]);
    let report = retired(app).await;
    // The whole group is one root.
    assert_eq!(report.actors().len(), 1);
}

#[cfg(target_pointer_width = "64")]
#[tokio::test]
async fn a_restart_limit_no_supervisor_counts_is_refused_before_anything_starts() {
    let uncountable = NonZeroUsize::MAX;
    let mut app = App::begin().open().await.expect("the application opens");
    let refused = app
        .supervisor(
            SupervisorGroup::one_for_one()
                .restart_limit(uncountable, Duration::from_secs(1))
                .actor(member::<0>()),
        )
        .await
        .expect_err("the limit is refused");
    let StartupError::UncountableRestarts {
        max_restarts,
        started,
        ..
    } = refused
    else {
        panic!("expected an uncountable restart limit, got {refused:?}");
    };
    assert_eq!(max_restarts, uncountable);
    assert_eq!(started.actors().len(), 0);
}

/// An actor registered outside a group that calls one of its members.
struct Outsider {
    middle: ActorRef<Middle>,
}

#[bombay::actor]
impl Outsider {
    fn middle(&self) -> ActorRef<Middle> {
        self.middle.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_members_resolve_from_later_registrations_and_a_group_resolves_earlier_actors() {
    let builds = Builds::default();
    let mut prepared = App::begin().open().await.expect("the application starts");
    let earlier = prepared
        .actor(member::<1>())
        .await
        .expect("the application starts");
    let group = prepared
        .supervisor(
            SupervisorGroup::rest_for_one()
                .actor_factory(builds.counting(0, member::<0>))
                .actor_with(|group| Middle {
                    first: group.actor::<Member<0>, _>(),
                    count: 0,
                }),
        )
        .await
        .expect("the application starts");
    let outsider = prepared
        .actor(Outsider {
            middle: group.actor::<Middle, _>(),
        })
        .await
        .expect("the application starts");
    let relay = prepared
        .supervisor(SupervisorGroup::one_for_one().actor_factory({
            let earlier = earlier.clone();
            move || Relay {
                earlier: earlier.clone(),
            }
        }))
        .await
        .expect("the application starts");
    let prepared = prepared.ready().await.expect("the application starts");
    assert_eq!(builds.read(), [1, 0, 0]);

    let through_outsider = outsider.middle().await.expect("the outsider answers");
    let recorded_middle = through_outsider.record().await.ok();
    assert_eq!(recorded_middle, Some(1));
    assert_eq!(group.actor::<Middle, _>().count().await.ok(), Some(1));
    let recorded_earlier = relay.actor::<Relay, _>().record_earlier().await.ok();
    assert_eq!(recorded_earlier, Some(Some(1)));
    assert_eq!(earlier.count().await.ok(), Some(1));
    let report = retired_clean(prepared).await;
    // One root each for the lone actor, the outsider and the two groups.
    assert_eq!(report.actors().len(), 4);
}

/// A group member that records onto an actor registered outside its group.
#[derive(Clone)]
struct Relay {
    earlier: ActorRef<Member<1>>,
}

#[bombay::actor]
impl Relay {
    async fn record_earlier(&self) -> Option<u64> {
        self.earlier.record().await.ok()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_member_one_for_all_recovers_three_times_by_default() {
    let mut app = App::begin()
        .open()
        .await
        .expect("4-member one_for_all starts");
    let group = app
        .supervisor(
            SupervisorGroup::one_for_all()
                .actor(member::<0>())
                .actor(member::<1>())
                .actor(member::<2>())
                .actor(member::<3>()),
        )
        .await
        .expect("4-member one_for_all starts");
    let app = app.ready().await.expect("4-member one_for_all starts");
    let first = group.actor::<Member<0>, _>();
    let fourth = group.actor::<Member<3>, _>();
    for recovery in 0_u64..3 {
        let recorded = fourth.record().await.ok();
        assert_eq!(recorded, Some(1));
        let failed_call = first.fail().await;
        assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
        let expected_restarts = (recovery + 1) * 4;
        within(async {
            while app.supervision_tree().nodes[0].restarts < expected_restarts {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(answered(|| fourth.count()).await, 0);
    }
    let stopped = app.stopped();
    tokio::pin!(stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut stopped => break,
                _attempt = timeout(ATTEMPT, first.fail()) => {}
            }
        }
    })
    .await;
    assert_eq!(app.supervision_tree().nodes[0].restarts, 12);
    assert_eq!(app.supervision_tree().nodes[0].failures, 4);
    let _report = retired(app).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn four_member_rest_for_one_recovers_three_times_by_default() {
    // 4-member rest_for_one: first member recovers 3 full cascades; tail member
    // under restart_limit(1, 60s) recovers 4 single-tail replacements and stops on the 5th.
    let mut cascade = App::begin()
        .open()
        .await
        .expect("4-member rest_for_one starts");
    let group = cascade
        .supervisor(
            SupervisorGroup::rest_for_one()
                .actor(member::<0>())
                .actor(member::<1>())
                .actor(member::<2>())
                .actor(member::<3>()),
        )
        .await
        .expect("4-member rest_for_one starts");
    let cascade = cascade.ready().await.expect("4-member rest_for_one starts");
    let head = group.actor::<Member<0>, _>();
    let tail = group.actor::<Member<3>, _>();
    for recovery in 0_u64..3 {
        let recorded = tail.record().await.ok();
        assert_eq!(recorded, Some(1));
        let failed_call = head.fail().await;
        assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
        let expected_restarts = (recovery + 1) * 4;
        within(async {
            while cascade.supervision_tree().nodes[0].restarts < expected_restarts {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(answered(|| tail.count()).await, 0);
    }
    let cascade_stopped = cascade.stopped();
    tokio::pin!(cascade_stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut cascade_stopped => break,
                _attempt = timeout(ATTEMPT, head.fail()) => {}
            }
        }
    })
    .await;
    assert_eq!(cascade.supervision_tree().nodes[0].restarts, 12);
    assert_eq!(cascade.supervision_tree().nodes[0].failures, 4);
    let _report = retired(cascade).await;

    let one_recovery = NonZeroUsize::new(1).expect("non-zero");
    let mut tail_bound = App::begin()
        .open()
        .await
        .expect("4-member rest_for_one with limit 1 starts");
    let group = tail_bound
        .supervisor(
            SupervisorGroup::rest_for_one()
                .restart_limit(one_recovery, Duration::from_secs(60))
                .actor(member::<0>())
                .actor(member::<1>())
                .actor(member::<2>())
                .actor(member::<3>()),
        )
        .await
        .expect("4-member rest_for_one with limit 1 starts");
    let tail_bound = tail_bound
        .ready()
        .await
        .expect("4-member rest_for_one with limit 1 starts");
    let tail_only = group.actor::<Member<3>, _>();
    for replacement in 0_u64..4 {
        let recorded = tail_only.record().await.ok();
        assert_eq!(recorded, Some(1));
        let failed_call = tail_only.fail().await;
        assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
        let expected_restarts = replacement + 1;
        within(async {
            while tail_bound.supervision_tree().nodes[0].restarts < expected_restarts {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(answered(|| tail_only.count()).await, 0);
    }
    let tail_stopped = tail_bound.stopped();
    tokio::pin!(tail_stopped);
    within(async {
        loop {
            tokio::select! {
                biased;
                () = &mut tail_stopped => break,
                _attempt = timeout(ATTEMPT, tail_only.fail()) => {}
            }
        }
    })
    .await;
    assert_eq!(tail_bound.supervision_tree().nodes[0].restarts, 4);
    assert_eq!(tail_bound.supervision_tree().nodes[0].failures, 5);
    let _report = retired(tail_bound).await;
}

#[tokio::test]
async fn scaled_group_restart_limit_overflowing_u32_is_refused_and_rolls_back_earlier_actors() {
    let half_u32_plus_one =
        NonZeroUsize::new((u32::MAX as usize / 2) + 1).expect("positive restart limit");
    let mut app = App::begin().open().await.expect("the application opens");
    let direct_refused = app
        .supervisor(
            SupervisorGroup::one_for_all()
                .restart_limit(half_u32_plus_one, Duration::from_secs(5))
                .actor(member::<0>())
                .actor(member::<1>()),
        )
        .await
        .expect_err("scaled budget > u32::MAX must fail check before startup");
    let StartupError::UncountableRestarts {
        max_restarts,
        started,
        ..
    } = direct_refused
    else {
        panic!("expected UncountableRestarts, got {direct_refused:?}");
    };
    assert_eq!(max_restarts, half_u32_plus_one);
    assert_eq!(started.actors().len(), 0);

    // Deferred group check refusal retires earlier started registrations.
    let mut app = App::begin().open().await.expect("the application opens");
    app.actor(member::<2>())
        .await
        .expect("the earlier actor starts");
    let deferred_refused = app
        .supervisor(
            SupervisorGroup::one_for_all()
                .restart_limit(half_u32_plus_one, Duration::from_secs(5))
                .actor(member::<0>())
                .actor(member::<1>()),
        )
        .await
        .expect_err("deferred group refusal must roll back earlier actor");
    let StartupError::UncountableRestarts { started, .. } = deferred_refused else {
        panic!("expected UncountableRestarts rollback, got {deferred_refused:?}");
    };
    assert_eq!(started.actors().len(), 1);
}

#[derive(Clone)]
struct OrderedMember<const SLOT: u8> {
    log: Sender<u8>,
}

#[bombay::actor]
impl<const SLOT: u8> OrderedMember<SLOT> {
    fn fail(&mut self) -> u64 {
        panic!("ordered member {SLOT} fails");
    }
}

impl<const SLOT: u8> OrderedMember<SLOT> {
    fn on_initial_tick(&mut self) {
        let _sent = self.log.try_send(SLOT);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_members_start_and_recover_sequentially_in_declaration_order_and_format_debug() {
    let (tx, mut rx) = channel(32);
    let tx0 = tx.clone();
    let tx1 = tx.clone();
    let tx2 = tx;
    let group = SupervisorGroup::one_for_all()
        .actor_factory(move || {
            OrderedMember::<0> { log: tx0.clone() }
                .every(
                    Duration::from_secs(3600),
                    OrderedMember::<0>::on_initial_tick,
                )
                .initial_tick(InitialTick::Immediate)
        })
        .actor_with(move |_ctx| {
            OrderedMember::<1> { log: tx1.clone() }
                .every(
                    Duration::from_secs(3600),
                    OrderedMember::<1>::on_initial_tick,
                )
                .initial_tick(InitialTick::Immediate)
        })
        .actor_factory(move || {
            OrderedMember::<2> { log: tx2.clone() }
                .every(
                    Duration::from_secs(3600),
                    OrderedMember::<2>::on_initial_tick,
                )
                .initial_tick(InitialTick::Immediate)
        });
    let debug_text = format!("{group:?}");
    assert!(debug_text.contains("FromFactory"));
    assert!(debug_text.contains("FromGroup"));

    let mut app = App::begin().open().await.expect("ordered group starts");
    let group = app.supervisor(group).await.expect("ordered group starts");
    let app = app.ready().await.expect("ordered group starts");
    let initial = [
        within(rx.recv()).await.expect("slot 0"),
        within(rx.recv()).await.expect("slot 1"),
        within(rx.recv()).await.expect("slot 2"),
    ];
    assert_eq!(initial, [0, 1, 2]);

    let failed_call = group.actor::<OrderedMember<2>, _>().fail().await;
    assert!(matches!(failed_call, Err(LocalCallError::Unanswered)));
    let recovered = [
        within(rx.recv()).await.expect("recovered slot 0"),
        within(rx.recv()).await.expect("recovered slot 1"),
        within(rx.recv()).await.expect("recovered slot 2"),
    ];
    assert_eq!(recovered, [0, 1, 2]);
    retired_after_recovery(app).await;
}
