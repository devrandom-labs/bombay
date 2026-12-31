mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::{retired_clean, within};
use behavior_actors::TimerGeneration;
use behavior_actors::diagnostic::{DiagnosticAction, DiagnosticDisposition};
use bombay::behavior::{Recipient, ReplyRoute, User, delegate_transition};
use bombay::discovery::{
    Presence, PresenceEntry, PresenceError, PresenceMessage, PresenceOutcome, PresencePhase,
    PresenceReply, PresenceReport, PresenceVersion, PubSub, PubSubLimits, PubSubMessage,
    PubSubOutcome, Publication, Registry, RegistryError, RegistryMessage, RegistryResult,
    Resolution, Resolver, ResolverMessage, Topic, TopicMessage,
};
use bombay::prelude::{ActorEndpoint, ActorExt as _, App, MailAddr, Protocol, RunningApp, TimerId};
use core::num::NonZeroU64;
use core::time::Duration;
use templates::{Inbox, Route, admit, assert_drained, exchange, reply};

async fn started() -> RunningApp {
    let app = App::begin()
        .open()
        .await
        .expect("an application without registrations starts");
    app.ready()
        .await
        .expect("an application without registrations starts")
}

/// Retire the application and require its single launched template to retire clean.
async fn retired_template<P: Protocol<Addr = MailAddr>>(app: RunningApp, root: &ActorEndpoint<P>) {
    let report = retired_clean(app).await;
    let [template] = report.actors() else {
        panic!("the launched template is the application's only actor");
    };
    assert_eq!(template.address(), root.address());
}

#[tokio::test(flavor = "current_thread")]
async fn presence_expires_live_and_rejects_older_advertisements_after_expiry() {
    type Notice = PresenceReply<u8>;
    let root =
        Presence::<MailAddr, _, Route<Notice>>::new(|participant| TimerId(u64::from(*participant)))
            .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Notice>>().expect("presence client");
        let announce = |version, lifetime, reply_to| PresenceMessage::Announce {
            participant: 7,
            version: PresenceVersion(version),
            lifetime,
            reply_to,
        };
        let lifetime = Duration::from_millis(1);
        admit(&caller, &target, announce(2, lifetime, caller.recipient())).await;
        let announced = reply(&mut caller).await;
        assert_eq!(
            announced,
            PresenceReply::Outcome(PresenceOutcome::Announced {
                participant: 7,
                version: PresenceVersion(2),
                generation: TimerGeneration(0),
            })
        );
        let expired = reply(&mut caller).await;
        assert_eq!(
            expired,
            PresenceReply::Outcome(PresenceOutcome::Expired {
                participant: 7,
                version: PresenceVersion(2),
                generation: TimerGeneration(0),
            })
        );

        let stale_lifetime = Duration::from_secs(60);
        admit(
            &caller,
            &target,
            announce(1, stale_lifetime, caller.recipient()),
        )
        .await;
        let rejected = reply(&mut caller).await;
        assert_eq!(
            rejected,
            PresenceReply::Outcome(PresenceOutcome::Rejected(PresenceError::Stale {
                participant: 7,
                observed: PresenceVersion(1),
                current: PresenceVersion(2),
                lifetime: stale_lifetime,
            }))
        );
        admit(
            &caller,
            &target,
            PresenceMessage::Query {
                reply_to: caller.recipient(),
            },
        )
        .await;
        let report = reply(&mut caller).await;
        assert_eq!(
            report,
            PresenceReply::Report(PresenceReport {
                entries: vec![PresenceEntry {
                    participant: 7,
                    timer_id: TimerId(7),
                    phase: PresencePhase::Expired {
                        version: PresenceVersion(2),
                        generation: TimerGeneration(0),
                    },
                }],
            })
        );
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn pub_sub_removes_a_closed_subscriber_without_disturbing_other_subscriptions() {
    type Feed = Publication<&'static str, u8>;
    type Outcome = PubSubOutcome<&'static str, u8>;
    let root = PubSub::<&'static str, Inbox<Feed>, Route<Outcome>>::new(PubSubLimits::standard())
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("hub client");
        let reply_to = caller.recipient();
        let mut live = app.external::<Inbox<Feed>>().expect("live subscriber");
        let mut closed = app.external::<Inbox<Feed>>().expect("departing subscriber");
        let mut other = app
            .external::<Inbox<Feed>>()
            .expect("other topic subscriber");
        let closed_route = closed.recipient();
        for (topic, subscriber) in [
            ("news", live.recipient()),
            ("news", closed_route.clone()),
            ("weather", other.recipient()),
        ] {
            let subscribe = PubSubMessage::Subscribe {
                topic,
                subscriber: ReplyRoute::Established(subscriber),
                reply_to: reply_to.clone(),
            };
            let subscribed = exchange(&mut caller, &target, subscribe).await;
            assert_eq!(subscribed, PubSubOutcome::Subscribed { topic });
        }
        let publish = |topic, value| PubSubMessage::Publish {
            topic,
            value,
            reply_to: reply_to.clone(),
        };
        let received = |topic, ordinal, value| Publication {
            topic,
            ordinal: NonZeroU64::new(ordinal).expect("ordinals start at one"),
            value,
        };
        let first = exchange(&mut caller, &target, publish("news", 10)).await;
        assert_eq!(offered(&first), ("news", 2));
        let initial = [reply(&mut live).await, reply(&mut closed).await];
        assert_eq!(initial, [received("news", 1, 10), received("news", 1, 10)]);
        closed.close_admission();

        let during = exchange(&mut caller, &target, publish("news", 20)).await;
        assert_eq!(offered(&during), ("news", 2));
        assert_eq!(reply(&mut live).await, received("news", 2, 20));
        // The refused offer already removed the closed subscriber.
        let leave = PubSubMessage::Unsubscribe {
            topic: "news",
            subscriber: closed_route.address(),
            reply_to: reply_to.clone(),
        };
        let left = exchange(&mut caller, &target, leave).await;
        assert_eq!(left, PubSubOutcome::NotSubscribed { topic: "news" });
        let after = exchange(&mut caller, &target, publish("news", 30)).await;
        assert_eq!(offered(&after), ("news", 1));
        assert_eq!(reply(&mut live).await, received("news", 3, 30));
        let weather = exchange(&mut caller, &target, publish("weather", 40)).await;
        assert_eq!(offered(&weather), ("weather", 1));
        assert_eq!(reply(&mut other).await, received("weather", 1, 40));
        // A refused offer is a typed removal, not a failure of the hub.
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut live).await;
        assert_drained(&mut closed).await;
        assert_drained(&mut other).await;
    })
    .await;
}

/// The topic of an accepted publication, and how many subscribers it was offered to.
fn offered(outcome: &PubSubOutcome<&'static str, u8>) -> (&'static str, usize) {
    match outcome {
        PubSubOutcome::Offered {
            topic, subscribers, ..
        } => (*topic, subscribers.get()),
        other => panic!("the hub offers the value, got {other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn topic_fans_out_once_per_subscriber_and_unsubscribe_leaves_the_survivor() {
    let root = Topic::<MailAddr, u8, Route<u8>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut first = app.external::<Inbox<u8>>().expect("first subscriber");
        let mut second = app.external::<Inbox<u8>>().expect("second subscriber");
        for subscriber in [first.recipient(), second.recipient(), first.recipient()] {
            admit(&first, &target, TopicMessage::Subscribe(subscriber)).await;
        }
        admit(&first, &target, TopicMessage::Publish(10)).await;
        let first_publication = reply(&mut first).await;
        let second_publication = reply(&mut second).await;
        assert_eq!(first_publication, 10);
        assert_eq!(second_publication, 10);
        admit(
            &first,
            &target,
            TopicMessage::Unsubscribe(first.recipient()),
        )
        .await;
        admit(&first, &target, TopicMessage::Publish(20)).await;
        let survivor = reply(&mut second).await;
        assert_eq!(survivor, 20);
        retired_template(app, &root).await;
        assert_drained(&mut first).await;
        assert_drained(&mut second).await;
    })
    .await;
}

#[test]
fn registry_rejects_a_stale_unbind_and_retains_the_live_binding() {
    type Service = Inbox<u8>;
    type Lookup = RegistryResult<&'static str, Service>;
    type Rejection = RegistryError<&'static str, Service>;
    let diagnostics = Recipient::<Inbox<Rejection>>::global(MailAddr(49));
    let mut registry = Registry::<MailAddr, _, Service, Recipient<Inbox<Lookup>>>::new()
        .with_diagnostics(DiagnosticDisposition::deliver_to(diagnostics));
    let recipient = Recipient::global(MailAddr(43));
    let stale = Recipient::global(MailAddr(47));
    let bound = delegate_transition(
        &mut registry,
        User::new(
            MailAddr(41),
            RegistryMessage::Bind {
                key: "catalog",
                recipient,
            },
        ),
    );
    assert!(bound.is_ok());
    let actions = delegate_transition(
        &mut registry,
        User::new(
            MailAddr(41),
            RegistryMessage::Unbind {
                key: "catalog",
                recipient: stale,
            },
        ),
    )
    .expect("a stale unbind must not terminate the shared registry");
    assert_eq!(actions.sends.diagnostics.len(), 1);
    let DiagnosticAction::Deliver {
        route: _,
        diagnostic:
            RegistryError::StaleBinding {
                key,
                recipient: rejected,
                current,
            },
    } = actions.sends.diagnostics[0]
    else {
        panic!("the registry must report the exact stale registry rejection");
    };
    assert_eq!(key, "catalog");
    assert_eq!(rejected, stale);
    assert_eq!(current, recipient);
    assert_eq!(registry.bindings(), &[("catalog", recipient)]);
}

#[tokio::test(flavor = "current_thread")]
async fn stale_unbind_preserves_the_live_registry_after_its_committed_lookup() {
    type Service = Inbox<u8>;
    type Lookup = RegistryResult<&'static str, Service>;
    let root = Registry::<MailAddr, _, Service, Route<Lookup>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Lookup>>().expect("registry client");
        let service = app.external::<Service>().expect("bound service");
        let obsolete = app.external::<Service>().expect("obsolete service");
        let recipient = Recipient::global(service.address());
        let stale = Recipient::global(obsolete.address());
        admit(
            &caller,
            &target,
            RegistryMessage::Bind {
                key: "catalog",
                recipient,
            },
        )
        .await;
        admit(
            &caller,
            &target,
            RegistryMessage::Lookup {
                key: "catalog",
                reply_to: caller.recipient(),
            },
        )
        .await;
        let RegistryResult::Found {
            key,
            recipient: found,
        } = reply(&mut caller).await
        else {
            panic!("the live registry must report the committed binding");
        };
        assert_eq!(key, "catalog");
        assert_eq!(found, recipient);
        admit(
            &caller,
            &target,
            RegistryMessage::Unbind {
                key: "catalog",
                recipient: stale,
            },
        )
        .await;
        admit(
            &caller,
            &target,
            RegistryMessage::Lookup {
                key: "catalog",
                reply_to: caller.recipient(),
            },
        )
        .await;
        let RegistryResult::Found {
            key: retained_key,
            recipient: retained,
        } = reply(&mut caller).await
        else {
            panic!("the live registry must survive a stale unbind and retain its binding");
        };
        assert_eq!(retained_key, "catalog");
        assert_eq!(retained, recipient);
        retired_template(app, &root).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn resolver_replies_with_the_configured_recipient_or_a_missing_key() {
    type Service = Inbox<u8>;
    type Lookup = Resolution<&'static str, Service>;
    let mut app = started().await;
    let service = app.external::<Service>().expect("resolvable service");
    let recipient = Recipient::global(service.address());
    let root =
        Resolver::<MailAddr, _, Service, Route<Lookup>>::from_bindings(&[("catalog", recipient)])
            .expect("unique binding")
            .stop_on_shutdown();
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Lookup>>().expect("resolver client");
        admit(
            &caller,
            &target,
            ResolverMessage::Resolve {
                key: "catalog",
                reply_to: caller.recipient(),
            },
        )
        .await;
        let Resolution::Found {
            key,
            recipient: resolved,
        } = reply(&mut caller).await
        else {
            panic!("the configured service must resolve");
        };
        assert_eq!(key, "catalog");
        assert_eq!(resolved, recipient);

        admit(
            &caller,
            &target,
            ResolverMessage::Resolve {
                key: "unknown",
                reply_to: caller.recipient(),
            },
        )
        .await;
        let missing = reply(&mut caller).await;
        assert!(matches!(missing, Resolution::Missing { key: "unknown" }));
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}
