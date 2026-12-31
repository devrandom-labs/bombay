//! Non-waiting mailbox attempts: `calls::try_tell`, `LocalClient::try_send`
//! and `EndpointRef::try_send` return a refused message instead of waiting.
//!
//! Every test runs its actors on one thread and does not await between two attempts,
//! so no actor can drain a mailbox or finish activating in between.

mod application_support;

use core::ptr;
use std::sync::Barrier;
use std::thread;

use application_support::{retired_clean, within};
use bombay::prelude::*;
use bombay::{MailboxCapacity, Pooled, VirtualActorsSpec};
use tokio::runtime::Handle;

/// The mailbox slots `MailboxCapacity::new(1)` provides: the runtime minimum.
const SLOTS: usize = 2;

#[derive(Clone, Default)]
struct Inbox {
    entries: Vec<String>,
}

#[bombay::actor]
impl Inbox {
    fn record(&mut self, entry: String) {
        self.entries.push(entry);
    }

    fn entries(&self) -> Vec<String> {
        self.entries.clone()
    }
}

type InboxCall = <Inbox as MethodCalls>::Call;

fn record(entry: String) -> InboxCall {
    InboxCall::record(entry, CallReply::detached())
}

fn recorded(call: InboxCall) -> String {
    match call {
        InboxCall::record(entry, _) => entry,
        InboxCall::entries(_) => panic!("expected the refused record call"),
    }
}

fn smallest_mailbox() -> MailboxCapacity {
    MailboxCapacity::new(1).expect("one slot is a valid capacity")
}

/// Fill an idle `inbox` through `try_tell` and return the admitted entries.
fn fill(inbox: &ActorRef<Inbox>) -> Vec<String> {
    let entries: Vec<String> = (0..SLOTS).map(|slot| format!("admitted {slot}")).collect();
    for entry in &entries {
        let admitted = calls::try_tell(inbox).record(entry.clone());
        assert!(
            admitted.is_ok(),
            "an idle mailbox admits {entry}: {admitted:?}"
        );
    }
    entries
}

fn assert_full(inbox: &ActorRef<Inbox>) {
    let told = calls::try_tell(inbox).record("refused".to_owned());
    assert!(
        matches!(told, Err(LocalTrySendError::Full(()))),
        "expected Full, got {told:?}"
    );
    let entry = "returned intact".to_owned();
    let allocation = entry.as_ptr();
    let sent = calls::local(inbox).try_send(record(entry));
    let Err(LocalTrySendError::Full(call)) = sent else {
        panic!("expected Full with the original call, got {sent:?}");
    };
    let entry = recorded(call);
    assert_eq!(entry, "returned intact");
    assert!(ptr::eq(entry.as_ptr(), allocation));
}

fn assert_closed(inbox: &ActorRef<Inbox>) {
    let told = calls::try_tell(inbox).record("refused".to_owned());
    assert!(
        matches!(told, Err(LocalTrySendError::Closed(()))),
        "expected Closed, got {told:?}"
    );
    let entry = "returned intact".to_owned();
    let allocation = entry.as_ptr();
    let sent = calls::local(inbox).try_send(record(entry));
    let Err(LocalTrySendError::Closed(call)) = sent else {
        panic!("expected Closed with the original call, got {sent:?}");
    };
    let entry = recorded(call);
    assert_eq!(entry, "returned intact");
    assert!(ptr::eq(entry.as_ptr(), allocation));
}

/// A full mailbox refuses, keeps exactly what it admitted, and admits again
/// once drained.
async fn assert_refuses_only_while_full(inbox: &ActorRef<Inbox>) {
    let mut expected = fill(inbox);
    assert_full(inbox);
    assert_eq!(
        within(inbox.entries())
            .await
            .expect("the inbox answers once drained"),
        expected
    );
    expected.push("after draining".to_owned());
    let admitted = calls::try_tell(inbox).record("after draining".to_owned());
    assert!(
        admitted.is_ok(),
        "a drained mailbox admits again: {admitted:?}"
    );
    assert_eq!(
        within(inbox.entries()).await.expect("the inbox answers"),
        expected
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_actor_refuses_at_once_while_full_and_after_retiring() {
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let inbox = within(app.actor(Inbox::default()))
        .await
        .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    assert_refuses_only_while_full(&inbox).await;
    let _report = retired_clean(app).await;
    assert_closed(&inbox);
}

#[tokio::test(flavor = "current_thread")]
async fn an_endpoint_refuses_at_once_and_returns_the_exact_message() {
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let inbox = within(app.actor(Inbox::default()))
        .await
        .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    let endpoint = calls::endpoint(&inbox).expect("a single actor has an endpoint");
    for slot in 0..SLOTS {
        let admitted = endpoint.try_send(record(format!("admitted {slot}")));
        assert!(
            admitted.is_ok(),
            "an idle mailbox admits slot {slot}: {admitted:?}"
        );
    }
    let entry = "returned intact".to_owned();
    let allocation = entry.as_ptr();
    let sent = endpoint.try_send(record(entry));
    let Err(LocalTrySendError::Full(call)) = sent else {
        panic!("expected Full with the original message, got {sent:?}");
    };
    let entry = recorded(call);
    assert!(ptr::eq(entry.as_ptr(), allocation));
    assert_eq!(
        within(inbox.entries()).await.expect("the inbox answers"),
        ["admitted 0", "admitted 1"]
    );

    let _report = retired_clean(app).await;
    let sent = endpoint.try_send(record(entry));
    let Err(LocalTrySendError::Closed(call)) = sent else {
        panic!("expected Closed with the original message, got {sent:?}");
    };
    let entry = recorded(call);
    assert_eq!(entry, "returned intact");
    assert!(ptr::eq(entry.as_ptr(), allocation));
}

#[tokio::test(flavor = "current_thread")]
async fn a_fifo_pool_refuses_at_once_while_full_and_after_retiring() {
    let pool: Pooled<Inbox> = Inbox::default().workers(1).backlog(8);
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let inbox = within(app.actor(pool))
        .await
        .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    assert_refuses_only_while_full(&inbox).await;
    let _report = retired_clean(app).await;
    assert_closed(&inbox);
}

#[tokio::test(flavor = "current_thread")]
async fn a_keyed_pool_refuses_at_once_while_full_and_after_retiring() {
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let pool = within(app.actor(Inbox::default().keyed_workers::<String>(1).backlog(8)))
        .await
        .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    let inbox = pool.for_key("alice");
    assert_refuses_only_while_full(&inbox).await;
    let _report = retired_clean(app).await;
    assert_closed(&inbox);
}

#[tokio::test(flavor = "current_thread")]
async fn a_virtual_actor_keeps_its_activating_message_and_never_lets_a_later_one_overtake() {
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let family = within(app.actor(VirtualActorsSpec::<Inbox, String>::new(
        VirtualActorPolicy::standard(),
    )))
    .await
    .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    let inbox = family.for_key("alice");
    let admitted = calls::try_tell(&inbox).record("activating".to_owned());
    assert!(
        admitted.is_ok(),
        "a dormant key admits the message that activates it: {admitted:?}"
    );
    assert_full(&inbox);
    assert_eq!(
        within(inbox.entries()).await.expect("the key activated"),
        ["activating"]
    );

    // The active incarnation now takes attempts in its own bounded mailbox.
    let mut expected = vec!["activating".to_owned()];
    expected.extend(fill(&inbox));
    assert_full(&inbox);
    assert_eq!(
        within(inbox.entries())
            .await
            .expect("the active key answers"),
        expected
    );

    // A retiring incarnation takes nothing, but the key stays open.
    assert!(family.passivate("alice").expect("the family is running"));
    assert_full(&inbox);
    within(async {
        while family.active_count() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    within(async {
        while calls::try_tell(&inbox)
            .record("reactivating".to_owned())
            .is_err()
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        within(inbox.entries()).await.expect("the key reactivated"),
        ["reactivating"]
    );

    let _report = retired_clean(app).await;
    assert_closed(&inbox);
}

/// The actor thread is blocked during each race, so no activation can finish: the one
/// attempt that starts it is admitted, and every other must be refused at once instead of
/// queueing behind it.
#[tokio::test(flavor = "current_thread")]
async fn racing_attempts_on_a_dormant_key_admit_only_the_one_that_activates_it() {
    const ROUNDS: usize = 500;
    const RACERS: usize = 4;

    let mut app = within(App::begin().open())
        .await
        .expect("the application starts");
    let family = within(app.actor(VirtualActorsSpec::<Inbox, String>::new(
        VirtualActorPolicy::standard(),
    )))
    .await
    .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    let runtime = Handle::current();
    for round in 0..ROUNDS {
        let key = format!("key {round}");
        let inbox = family.for_key(&key);
        let start = Barrier::new(RACERS);
        let outcomes: Vec<Result<(), LocalTrySendError<()>>> = thread::scope(|scope| {
            let racers: Vec<_> = (0..RACERS)
                .map(|_| {
                    scope.spawn(|| {
                        let _runtime = runtime.enter();
                        start.wait();
                        calls::try_tell(&inbox).record("raced".to_owned())
                    })
                })
                .collect();
            racers
                .into_iter()
                .map(|racer| racer.join().expect("an attempt never panics"))
                .collect()
        });
        let admitted = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        let refused = outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Err(LocalTrySendError::Full(()))))
            .count();
        assert_eq!(
            [admitted, refused],
            [1, RACERS - 1],
            "round {round}: {outcomes:?}"
        );
        assert_eq!(
            within(inbox.entries()).await.expect("the key activated"),
            ["raced"]
        );
        // Capacity is bounded, so each key retires before the next round.
        assert!(
            family
                .passivate(&format!("key {round}"))
                .expect("the family is running")
        );
    }
    let _report = retired_clean(app).await;
}

/// Attempts its own key from inside a turn, which production code must never
/// do: only there is a slot free while an earlier delivery is still waiting.
#[derive(Default)]
struct Overtaker {
    notes: Vec<&'static str>,
}

#[bombay::actor]
impl Overtaker {
    fn attempt(&mut self, own: ActorRef<Self>) {
        let outcome = calls::try_tell(&own).note("overtook");
        self.notes.push(match outcome {
            Err(LocalTrySendError::Full(())) => "refused",
            _ => "not refused",
        });
    }

    fn note(&mut self, note: &'static str) {
        self.notes.push(note);
    }

    fn notes(&self) -> Vec<&'static str> {
        self.notes.clone()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_virtual_actor_attempt_never_overtakes_an_undelivered_call() {
    let mut app = within(App::begin().mailbox_capacity(smallest_mailbox()).open())
        .await
        .expect("the application starts");
    let family = within(app.actor(VirtualActorsSpec::<Overtaker, String>::new(
        VirtualActorPolicy::standard(),
    )))
    .await
    .expect("the application starts");
    let app = within(app.ready()).await.expect("the application starts");
    let actor = family.for_key("alice");
    let before = within(actor.notes()).await.expect("the key activates");
    assert_eq!(before, Vec::<&str>::new());

    // Both slots are taken, so the awaited call is dispatched but undelivered
    // when the actor's next turn frees one.
    assert!(calls::try_tell(&actor).attempt(actor.clone()).is_ok());
    assert!(calls::try_tell(&actor).note("filler").is_ok());
    within(actor.note("dispatched"))
        .await
        .expect("the call runs");
    assert_eq!(
        within(actor.notes()).await.expect("the key answers"),
        ["refused", "filler", "dispatched"]
    );
    let _report = retired_clean(app).await;
}

#[test]
fn a_refusal_projects_its_message_and_never_prints_it() {
    let refused = LocalTrySendError::Full("secret".to_owned());
    assert_eq!(format!("{refused:?}"), "Full { .. }");
    assert_eq!(refused.to_string(), "the actor's mailbox is full");
    let LocalTrySendError::Full(length) = refused.map_message(|message| message.len()) else {
        panic!("projection keeps the refusal");
    };
    assert_eq!(length, 6);
    assert_eq!(
        LocalTrySendError::Closed("kept".to_owned()).into_message(),
        "kept"
    );
}
