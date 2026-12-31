mod application_support;
#[path = "application_support/templates.rs"]
mod templates;

use application_support::{retired, retired_clean, within};
use behavior_actors::TimerGeneration;
use bombay::behavior::{Recipient, User, delegate_transition};
use bombay::prelude::{
    ActorEndpoint, ActorExt as _, App, Crash, EstablishedRecipient, ExternalActor, MailAddr,
    Protocol, RunningApp, TimerId,
};
use bombay::routing::{
    AcknowledgementError, AcknowledgementMessage, AcknowledgementOutcome, Acknowledgements,
    BreakerAttempt, BreakerMessage, BreakerOutcome, BreakerRejection, Buffer, BufferConfiguration,
    BufferMessage, BufferOutcome, BufferRejection, CircuitBreaker, CorrelationResult,
    CorrelationState, Correlator, CorrelatorError, CorrelatorMessage, Deduplicator,
    DeduplicatorMessage, DeduplicatorOutcome, OrderGate, OrderGateMessage, OrderGateOutcome,
    OverflowPolicy, PriorityQueue, PriorityQueueMessage, PriorityQueueOutcome,
    PriorityQueueRejection, RateLimiter, RateLimiterMessage, RateLimiterOutcome, RatePolicy,
    RoundRobin, Router, RouterMessage, Sequence, Sequencer, SequencerMessage, SequencerOutcome,
};
use bombay::{ActorFailureAssessment, RetirementAssessment};
use core::num::NonZeroU32;
use core::time::Duration;
use std::time::Instant;
use templates::{Inbox, Route, admit, assert_drained, assert_pending, exchange, reply};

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

/// Require the single launched template to have failed its own transition and
/// retire the application with that failure reported.
async fn retired_failed<P: Protocol<Addr = MailAddr>>(app: RunningApp, root: &ActorEndpoint<P>) {
    assert_eq!(within(root.termination()).await, Err(Crash::Failed));
    let report = retired(app).await;
    let [template] = report.actors() else {
        panic!("the launched template is the application's only actor");
    };
    assert_eq!(template.address(), root.address());
    assert_eq!(
        template.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        template.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[tokio::test(flavor = "current_thread")]
async fn acknowledgements_count_each_required_participant_once() {
    type Outcome = AcknowledgementOutcome<u8, &'static str>;
    let root = Acknowledgements::<MailAddr, _, _, Route<Outcome>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
            .external::<Inbox<Outcome>>()
            .expect("acknowledgement client");
        let route = caller.recipient();
        let started = exchange(
            &mut caller,
            &target,
            AcknowledgementMessage::Begin {
                key: 7,
                participants: vec!["storage", "network", "storage"],
                reply_to: route.clone(),
            },
        )
        .await;
        assert_eq!(
            started,
            AcknowledgementOutcome::Started {
                key: 7,
                remaining: 2
            }
        );
        let acknowledge = |participant| AcknowledgementMessage::Acknowledge {
            key: 7,
            participant,
            reply_to: route.clone(),
        };
        let first = exchange(&mut caller, &target, acknowledge("storage")).await;
        assert_eq!(
            first,
            AcknowledgementOutcome::Acknowledged {
                key: 7,
                participant: "storage",
                remaining: 1
            }
        );
        let duplicate = exchange(&mut caller, &target, acknowledge("storage")).await;
        assert_eq!(
            duplicate,
            AcknowledgementOutcome::Rejected(AcknowledgementError::DuplicateParticipant {
                key: 7,
                participant: "storage"
            })
        );
        let last = exchange(&mut caller, &target, acknowledge("network")).await;
        assert_eq!(last, AcknowledgementOutcome::Completed { key: 7 });
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn buffer_returns_overflow_and_releases_the_original_fifo_prefix() {
    type Outcome = BufferOutcome<&'static str>;
    let capacity = BufferConfiguration::new(2, OverflowPolicy::Reject).expect("nonzero capacity");
    let root = Buffer::<MailAddr, _, Route<&str>, Route<Outcome>>::new(capacity).stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("buffer client");
        let mut destination = app.external::<Inbox<&str>>().expect("buffer destination");
        let route = caller.recipient();
        let offer = |value| BufferMessage::Offer {
            value,
            reply_to: route.clone(),
        };
        for (value, depth) in [("first", 1), ("second", 2)] {
            let accepted = exchange(&mut caller, &target, offer(value)).await;
            assert_eq!(accepted, BufferOutcome::Accepted { depth });
        }
        let overflow = exchange(&mut caller, &target, offer("third")).await;
        assert_eq!(
            overflow,
            BufferOutcome::Rejected {
                value: "third",
                reason: BufferRejection::Full
            }
        );
        assert_pending(&mut destination).await;

        for (value, remaining) in [("first", 1), ("second", 0)] {
            let released = exchange(
                &mut caller,
                &target,
                BufferMessage::Release {
                    to: destination.recipient(),
                    reply_to: route.clone(),
                },
            )
            .await;
            assert_eq!(released, BufferOutcome::Released { remaining });
            let received = reply(&mut destination).await;
            assert_eq!(received, value);
        }
        let empty = exchange(
            &mut caller,
            &target,
            BufferMessage::Release {
                to: destination.recipient(),
                reply_to: route,
            },
        )
        .await;
        assert_eq!(empty, BufferOutcome::Empty);
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

type Breaker = CircuitBreaker<MailAddr, Route<BreakerOutcome>>;

async fn open_breaker(
    caller: &mut ExternalActor<Inbox<BreakerOutcome>>,
    target: &EstablishedRecipient<Breaker>,
) {
    let request = BreakerMessage::Admit {
        reply_to: caller.recipient(),
    };
    let admitted = exchange(caller, target, request).await;
    assert_eq!(
        admitted,
        BreakerOutcome::Admitted {
            attempt: BreakerAttempt(0)
        }
    );
    let opened = exchange(
        caller,
        target,
        BreakerMessage::Failed {
            attempt: BreakerAttempt(0),
        },
    )
    .await;
    assert_eq!(
        opened,
        BreakerOutcome::Opened {
            attempt: BreakerAttempt(0),
            generation: TimerGeneration(0)
        }
    );
}

#[tokio::test(flavor = "current_thread")]
async fn circuit_breaker_rejects_admission_before_its_reset_is_due() {
    // The reset deadline is beyond the five-second application test window.
    let root = Breaker::new(NonZeroU32::MIN, Duration::from_secs(60), TimerId(3))
        .expect("positive reset delay")
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
            .external::<Inbox<BreakerOutcome>>()
            .expect("breaker client");
        open_breaker(&mut caller, &target).await;
        let request = BreakerMessage::Admit {
            reply_to: caller.recipient(),
        };
        let rejected = exchange(&mut caller, &target, request).await;
        assert_eq!(
            rejected,
            BreakerOutcome::Rejected(BreakerRejection::Open {
                generation: TimerGeneration(0)
            })
        );
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn circuit_breaker_admits_one_half_open_probe_and_rejects_a_second() {
    let root = Breaker::new(NonZeroU32::MIN, Duration::from_millis(1), TimerId(3))
        .expect("positive reset delay")
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
            .external::<Inbox<BreakerOutcome>>()
            .expect("breaker client");
        let route = caller.recipient();
        let request = || BreakerMessage::Admit {
            reply_to: route.clone(),
        };
        open_breaker(&mut caller, &target).await;

        // There is no reset notification. Retry admission until the live timer opens the probe slot.
        loop {
            match exchange(&mut caller, &target, request()).await {
                BreakerOutcome::ProbeAdmitted {
                    attempt: BreakerAttempt(1),
                } => break,
                BreakerOutcome::Rejected(BreakerRejection::Open {
                    generation: TimerGeneration(0),
                }) => {
                    tokio::task::yield_now().await;
                }
                other => {
                    panic!("unexpected outcome while waiting for the reset timer: {other:?}")
                }
            }
        }
        let busy = exchange(&mut caller, &target, request()).await;
        assert_eq!(busy, BreakerOutcome::Rejected(BreakerRejection::Busy));
        let recovered = exchange(
            &mut caller,
            &target,
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(1),
            },
        )
        .await;
        assert_eq!(
            recovered,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(1)
            }
        );
        let closed = exchange(&mut caller, &target, request()).await;
        assert_eq!(
            closed,
            BreakerOutcome::Admitted {
                attempt: BreakerAttempt(2)
            }
        );
        let finished = exchange(
            &mut caller,
            &target,
            BreakerMessage::Succeeded {
                attempt: BreakerAttempt(2),
            },
        )
        .await;
        assert_eq!(
            finished,
            BreakerOutcome::Succeeded {
                attempt: BreakerAttempt(2)
            }
        );
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn deduplicator_returns_duplicate_payloads_and_reuses_a_key_only_after_eviction() {
    type Outcome = DeduplicatorOutcome<u8, &'static str>;
    let root = Deduplicator::<MailAddr, _, _, Route<&str>, Route<Outcome>>::new(1)
        .expect("nonzero retention")
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
            .external::<Inbox<Outcome>>()
            .expect("deduplication client");
        let mut destination = app
            .external::<Inbox<&str>>()
            .expect("deduplication destination");
        let route = caller.recipient();
        let to = destination.recipient();
        let deliver = |key, value| DeduplicatorMessage::Deliver {
            key,
            value,
            to: to.clone(),
            reply_to: route.clone(),
        };
        let first = exchange(&mut caller, &target, deliver(7, "first")).await;
        assert_eq!(
            first,
            DeduplicatorOutcome::Delivered {
                key: 7,
                evicted: None
            }
        );
        let received = reply(&mut destination).await;
        assert_eq!(received, "first");
        let duplicate = exchange(&mut caller, &target, deliver(7, "duplicate")).await;
        assert_eq!(
            duplicate,
            DeduplicatorOutcome::Duplicate {
                key: 7,
                value: "duplicate"
            }
        );
        assert_pending(&mut destination).await;
        for (key, value, evicted) in [(8, "eviction", 7), (7, "reused", 8)] {
            let outcome = exchange(&mut caller, &target, deliver(key, value)).await;
            assert_eq!(
                outcome,
                DeduplicatorOutcome::Delivered {
                    key,
                    evicted: Some(evicted)
                }
            );
            let received = reply(&mut destination).await;
            assert_eq!(received, value);
        }
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn order_gate_releases_in_key_order_and_refuses_to_move_its_watermark_backwards() {
    type Outcome = OrderGateOutcome<u8, &'static str>;
    let root = OrderGate::<MailAddr, _, _, Route<&str>, Route<Outcome>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("order gate client");
        let mut destination = app
            .external::<Inbox<&str>>()
            .expect("order gate destination");
        let route = caller.recipient();
        for (key, value, held) in [(2, "second", 1), (1, "first", 2), (3, "third", 3)] {
            let outcome = exchange(
                &mut caller,
                &target,
                OrderGateMessage::Hold {
                    key,
                    value,
                    to: destination.recipient(),
                    reply_to: route.clone(),
                },
            )
            .await;
            assert_eq!(outcome, OrderGateOutcome::Held { key, held });
        }
        assert_pending(&mut destination).await;
        let open = |through| OrderGateMessage::OpenThrough {
            through,
            reply_to: route.clone(),
        };
        let opened = exchange(&mut caller, &target, open(2)).await;
        assert_eq!(
            opened,
            OrderGateOutcome::Opened {
                through: 2,
                released: 2,
                held: 1
            }
        );
        for expected in ["first", "second"] {
            let received = reply(&mut destination).await;
            assert_eq!(received, expected);
        }
        let stale = exchange(&mut caller, &target, open(1)).await;
        assert_eq!(
            stale,
            OrderGateOutcome::StaleOpening {
                requested: 1,
                current: 2
            }
        );
        assert_pending(&mut destination).await;
        let opened = exchange(&mut caller, &target, open(3)).await;
        assert_eq!(
            opened,
            OrderGateOutcome::Opened {
                through: 3,
                released: 1,
                held: 0
            }
        );
        let received = reply(&mut destination).await;
        assert_eq!(received, "third");
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn priority_queue_refuses_overflow_and_preserves_fifo_for_equal_priorities() {
    type Outcome = PriorityQueueOutcome<&'static str, u8>;
    let root = PriorityQueue::<MailAddr, _, _, Route<&str>, Route<Outcome>>::new(3)
        .expect("nonzero capacity")
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("priority client");
        let mut destination = app.external::<Inbox<&str>>().expect("priority destination");
        let route = caller.recipient();
        let offer = |value, priority| PriorityQueueMessage::Offer {
            value,
            priority,
            reply_to: route.clone(),
        };
        for (value, priority, depth) in [("low", 1, 1), ("first high", 2, 2), ("second high", 2, 3)]
        {
            let accepted = exchange(&mut caller, &target, offer(value, priority)).await;
            assert_eq!(accepted, PriorityQueueOutcome::Accepted { depth });
        }
        let overflow = exchange(&mut caller, &target, offer("overflow", 3)).await;
        assert_eq!(
            overflow,
            PriorityQueueOutcome::Rejected {
                value: "overflow",
                priority: 3,
                reason: PriorityQueueRejection::Full,
            }
        );
        for (value, remaining) in [("first high", 2), ("second high", 1), ("low", 0)] {
            let released = exchange(
                &mut caller,
                &target,
                PriorityQueueMessage::Release {
                    to: destination.recipient(),
                    reply_to: route.clone(),
                },
            )
            .await;
            assert_eq!(released, PriorityQueueOutcome::Released { remaining });
            let received = reply(&mut destination).await;
            assert_eq!(received, value);
        }
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rate_limiter_refuses_a_spent_burst_and_admits_again_after_its_interval() {
    type Outcome = RateLimiterOutcome<&'static str>;
    const INTERVAL: Duration = Duration::from_secs(10);
    let burst = NonZeroU32::new(2).expect("nonzero burst");
    let policy = RatePolicy::new(burst, INTERVAL).expect("a representable rate");
    let root =
        RateLimiter::<MailAddr, u8, _, Route<&str>, Route<Outcome>>::new(policy).stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("rate limit client");
        let mut destination = app
            .external::<Inbox<&str>>()
            .expect("rate limit destination");
        let route = caller.recipient();
        let to = destination.recipient();
        // The caller stamps each request. The limiter owns the rate, not a clock.
        let start = Instant::now();
        let replenished = start
            .checked_add(INTERVAL)
            .expect("a representable instant");
        let acquire = |partition, at, value| RateLimiterMessage::Acquire {
            partition,
            at,
            value,
            to: to.clone(),
            reply_to: route.clone(),
        };
        for value in ["first", "second"] {
            let admitted = exchange(&mut caller, &target, acquire(7, start, value)).await;
            assert_eq!(admitted, RateLimiterOutcome::Admitted);
            assert_eq!(reply(&mut destination).await, value);
        }
        let spent = exchange(&mut caller, &target, acquire(7, start, "next")).await;
        assert_eq!(
            spent,
            RateLimiterOutcome::Throttled {
                value: "next",
                retry_after: INTERVAL,
            }
        );
        assert_pending(&mut destination).await;
        let other = exchange(&mut caller, &target, acquire(8, start, "other")).await;
        assert_eq!(other, RateLimiterOutcome::Admitted);
        assert_eq!(reply(&mut destination).await, "other");

        let again = exchange(&mut caller, &target, acquire(7, replenished, "next")).await;
        assert_eq!(again, RateLimiterOutcome::Admitted);
        assert_eq!(reply(&mut destination).await, "next");
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn round_robin_router_skips_a_removed_destination() {
    let root = Router::<MailAddr, Route<&str>, _>::new(Vec::new(), RoundRobin::default())
        .stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut first = app.external::<Inbox<&str>>().expect("first route");
        let mut second = app.external::<Inbox<&str>>().expect("second route");
        for route in [first.recipient(), second.recipient()] {
            admit(&first, &target, RouterMessage::Add(route)).await;
        }
        for message in ["one", "two", "three"] {
            admit(&first, &target, RouterMessage::Route(message)).await;
        }
        let one = reply(&mut first).await;
        let two = reply(&mut second).await;
        let three = reply(&mut first).await;
        assert_eq!([one, two, three], ["one", "two", "three"]);

        admit(&first, &target, RouterMessage::Remove(second.recipient())).await;
        admit(&first, &target, RouterMessage::Route("four")).await;
        let four = tokio::select! {
            message = reply(&mut first) => message,
            message = reply(&mut second) => panic!("removed destination received {message}"),
        };
        assert_eq!(four, "four");
        retired_template(app, &root).await;
        assert_drained(&mut first).await;
        assert_drained(&mut second).await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn sequencer_holds_a_gap_preserves_the_first_offer_and_releases_in_order() {
    type Outcome = SequencerOutcome<&'static str>;
    let root =
        Sequencer::<MailAddr, _, Route<&str>, Route<Outcome>>::new(Sequence(10)).stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app.external::<Inbox<Outcome>>().expect("sequencer client");
        let mut destination = app
            .external::<Inbox<&str>>()
            .expect("sequencer destination");
        let route = caller.recipient();
        let to = destination.recipient();
        let offer = |sequence, value| SequencerMessage::Offer {
            sequence: Sequence(sequence),
            value,
            to: to.clone(),
            reply_to: route.clone(),
        };
        let held = exchange(&mut caller, &target, offer(11, "second")).await;
        assert_eq!(
            held,
            SequencerOutcome::Accepted {
                released: 0,
                buffered: 1
            }
        );
        let duplicate = exchange(&mut caller, &target, offer(11, "duplicate")).await;
        assert_eq!(
            duplicate,
            SequencerOutcome::Duplicate {
                sequence: Sequence(11),
                value: "duplicate"
            }
        );
        assert_pending(&mut destination).await;
        let filled = exchange(&mut caller, &target, offer(10, "first")).await;
        assert_eq!(
            filled,
            SequencerOutcome::Accepted {
                released: 2,
                buffered: 0
            }
        );
        let first = reply(&mut destination).await;
        let second = reply(&mut destination).await;
        assert_eq!([first, second], ["first", "second"]);
        let stale = exchange(&mut caller, &target, offer(10, "stale")).await;
        assert_eq!(
            stale,
            SequencerOutcome::Stale {
                sequence: Sequence(10),
                value: "stale",
                expected: Sequence(12)
            }
        );
        retired_template(app, &root).await;
        assert_drained(&mut caller).await;
        assert_drained(&mut destination).await;
    })
    .await;
}

#[test]
fn correlator_returns_an_unmatched_reply_and_keeps_the_pending_customer() {
    type ResultNotice = CorrelationResult<u8, &'static str>;
    let mut correlator = Correlator::<MailAddr, _, _, Recipient<Inbox<ResultNotice>>>::new();
    let route = Recipient::global(MailAddr(43));
    for key in [7, 8] {
        let begun = delegate_transition(
            &mut correlator,
            User::new(
                MailAddr(41),
                CorrelatorMessage::Begin {
                    key,
                    reply_to: route,
                },
            ),
        );
        assert!(begun.is_ok());
    }
    let matched = delegate_transition(
        &mut correlator,
        User::new(
            MailAddr(41),
            CorrelatorMessage::Resolve {
                key: 7,
                value: "matched",
            },
        ),
    );
    assert!(matched.is_ok());
    let Err(error) = delegate_transition(
        &mut correlator,
        User::new(
            MailAddr(41),
            CorrelatorMessage::Resolve {
                key: 9,
                value: "unmatched",
            },
        ),
    ) else {
        panic!("the unmatched value must be returned in the correlator failure");
    };
    assert_eq!(
        error,
        CorrelatorError::UnknownReply {
            key: 9,
            value: "unmatched"
        }
    );
    assert!(matches!(correlator.states(), [
        CorrelationState::Completed { key: 7 },
        CorrelationState::Pending { key: 8, reply_to },
    ] if *reply_to == route));
}

#[tokio::test(flavor = "current_thread")]
async fn correlator_does_not_resolve_a_pending_customer_with_an_unmatched_reply() {
    type ResultNotice = CorrelationResult<u8, &'static str>;
    let root = Correlator::<MailAddr, _, _, Route<ResultNotice>>::new().stop_on_shutdown();
    let mut app = started().await;
    let root = app.launch(root).await.expect("the template starts");
    within(async move {
        let target = root.established_recipient();
        let mut caller = app
            .external::<Inbox<ResultNotice>>()
            .expect("correlation client");
        let route = caller.recipient();
        for key in [7, 8] {
            admit(
                &caller,
                &target,
                CorrelatorMessage::Begin {
                    key,
                    reply_to: route.clone(),
                },
            )
            .await;
        }
        let matched = exchange(
            &mut caller,
            &target,
            CorrelatorMessage::Resolve {
                key: 7,
                value: "matched",
            },
        )
        .await;
        assert_eq!(
            matched,
            CorrelationResult::Resolved {
                key: 7,
                value: "matched"
            }
        );
        admit(
            &caller,
            &target,
            CorrelatorMessage::Resolve {
                key: 9,
                value: "unmatched",
            },
        )
        .await;
        retired_failed(app, &root).await;
        assert_drained(&mut caller).await;
    })
    .await;
}
