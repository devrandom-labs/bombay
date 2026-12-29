//! Machine contracts at the pure transition layer and through a running application.

#![allow(
    clippy::unwrap_used,
    reason = "test fixtures assert successful setup and acquired results"
)]

mod application_support;

use application_support::{retired, within};
use bombay::actors::ActorExt as _;
use bombay::behavior::{
    Actions, MessageProtocol, Never, NoBirths, Recipient, Step, User, delegate_transition,
    initialize,
};
use bombay::composition::InputLimit;
use bombay::prelude::{Crash, Exit, Machine, Move};
use bombay::{ActorFailureAssessment, App, MailAddr, MailboxCapacity, RetirementAssessment};

#[derive(Clone, Copy, Debug)]
enum Phase {
    Closed,
    Open(u8),
}

impl PartialEq for Phase {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Closed, Self::Closed) | (Self::Open(_), Self::Open(_))
        )
    }
}

#[derive(Debug)]
enum Command {
    Hold(Box<[u64]>),
    Deposit(Box<[u64]>),
    Refuse(Box<[u64]>),
    Open,
    Revise(u8),
    Stop,
}

#[derive(Default)]
struct Account {
    deposits: Vec<u64>,
    attempts: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct AccountError;

fn receive(
    phase: Phase,
    account: &mut Account,
    command: &Command,
) -> Result<Move<Phase>, AccountError> {
    match (phase, command) {
        (_, Command::Stop) => Ok(Move::Stop),
        (_, Command::Open) => Ok(Move::Goto(Phase::Open(1))),
        (Phase::Open(_), Command::Revise(revision)) => Ok(Move::Goto(Phase::Open(*revision))),
        (Phase::Closed, _) | (Phase::Open(_), Command::Hold(_)) => {
            account.attempts += 1;
            Ok(Move::Defer)
        }
        (Phase::Open(_), Command::Deposit(amounts)) => {
            account.deposits.extend_from_slice(amounts);
            Ok(Move::Stay)
        }
        (Phase::Open(_), Command::Refuse(amounts)) => {
            account.deposits.extend_from_slice(amounts);
            Err(AccountError)
        }
    }
}

fn continuing(actions: &Actions<MailAddr, Never, Vec<Never>, NoBirths>) {
    assert_eq!(actions.sends.as_slice(), []);
    assert!(actions.creates.is_empty());
    assert_eq!(actions.become_, Step::Continue);
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn refusal_preserves_progress_and_each_original_input() {
    let origins = [MailAddr(41), MailAddr(43)];
    let mut account =
        Machine::<MailAddr, _, _, _, _>::new(Account::default(), Phase::Closed, receive);
    let initialized = initialize(&mut account).unwrap();
    continuing(&initialized);
    let prefix: Box<[u64]> = Box::from([11_u64]);
    let prefix_pointer = prefix.as_ptr();
    let refused: Box<[u64]> = Box::from([17_u64]);
    let refused_pointer = refused.as_ptr();
    let suffix: Box<[u64]> = Box::from([19_u64]);
    let suffix_pointer = suffix.as_ptr();
    for (origin, command) in [
        (origins[0], Command::Hold(prefix)),
        (origins[0], Command::Deposit(Box::from([13_u64]))),
        (origins[1], Command::Refuse(refused)),
        (origins[0], Command::Deposit(suffix)),
    ] {
        let deferred = delegate_transition(&mut account, User::new(origin, command)).unwrap();
        continuing(&deferred);
    }
    let Err(error) = delegate_transition(&mut account, User::new(origins[0], Command::Open)) else {
        panic!("replaying the refused command fails the transition");
    };

    // Primary inversion oracle: the accepted Open from A cannot replace B's refusal.
    assert_eq!(error.event.from, origins[1]);
    assert_eq!(error.cause, AccountError);
    let Command::Refuse(payload) = error.event.message else {
        panic!("the error owns the refused command, not its replay trigger");
    };
    assert_eq!(payload.as_ptr(), refused_pointer);
    assert_eq!(payload.as_ref(), &[17]);
    assert_eq!(account.state().deposits, [13, 17]);
    let Phase::Open(revision) = account.phase() else {
        panic!("the accepted phase change survives the later refusal");
    };
    assert_eq!(revision, 1);
    let held = account.take();
    let repeated = account.take();
    assert_eq!(held.len(), 2);
    let mut held = held.into_iter();
    let prefix = held.next().unwrap();
    let suffix = held.next().unwrap();
    let tail = held.next();
    assert_eq!(prefix.from, origins[0]);
    let Command::Hold(payload) = prefix.message else {
        panic!("the reheld prefix remains before the unread suffix");
    };
    assert_eq!(payload.as_ptr(), prefix_pointer);
    assert_eq!(payload.as_ref(), &[11]);
    assert_eq!(suffix.from, origins[0]);
    let Command::Deposit(payload) = suffix.message else {
        panic!("the unread deposit remains in Machine custody");
    };
    assert_eq!(payload.as_ptr(), suffix_pointer);
    assert_eq!(payload.as_ref(), &[19]);
    assert!(tail.is_none());
    assert!(repeated.is_empty());
    assert_eq!(account.held(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn native_refusal_crashes_the_machine_and_reports_its_failure() {
    let capacity = MailboxCapacity::new(8).unwrap();
    let app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .unwrap();
    let mut app = app.ready().await.unwrap();
    let root = app
        .launch(
            Machine::<MailAddr, _, _, _, _>::new(Account::default(), Phase::Closed, receive)
                .stop_on_shutdown(),
        )
        .await
        .unwrap();
    let target = root.established_recipient();
    let first = app.external::<MessageProtocol<MailAddr, Never>>().unwrap();
    let second = app.external::<MessageProtocol<MailAddr, Never>>().unwrap();
    assert_ne!(first.address(), second.address());
    for (sender, command) in [
        (&first, Command::Hold(Box::from([11_u64]))),
        (&first, Command::Deposit(Box::from([13_u64]))),
        (&second, Command::Refuse(Box::from([17_u64]))),
        (&first, Command::Deposit(Box::from([19_u64]))),
        (&first, Command::Open),
    ] {
        within(sender.send(&target, command)).await.unwrap();
    }
    // A source omission that accepts the refusal must still stop.
    // A failed root may instead return this complete Stop on send.
    if let Err(original) = within(first.send(&target, Command::Stop)).await {
        assert!(matches!(original.into_message(), Command::Stop));
    }
    let termination = within(root.termination()).await;
    assert_eq!(termination, Err(Crash::Failed));
    let report = retired(app).await;
    let [machine] = report.actors() else {
        panic!("the launched machine is the application's only actor");
    };
    assert_eq!(machine.address(), root.address());
    assert_eq!(
        machine.retirement().retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        machine.retirement().failures(),
        ActorFailureAssessment::FailuresFound
    );
}

#[derive(Clone, Copy)]
enum Customer {
    Open,
    Closed,
}

#[tokio::test(flavor = "current_thread")]
async fn bounded_machine_delivers_complete_refusals_to_the_open_customer() {
    deposits(Customer::Open).await;
}

#[tokio::test(flavor = "current_thread")]
async fn bounded_machine_reports_closed_customer_refusals_as_retirement_failures() {
    deposits(Customer::Closed).await;
}

#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
async fn deposits(customer: Customer) {
    let capacity = MailboxCapacity::new(8).unwrap();
    let app = App::begin()
        .mailbox_capacity(capacity)
        .open()
        .await
        .unwrap();
    let mut app = app.ready().await.unwrap();
    let mut refused = app
        .external::<MessageProtocol<MailAddr, User<MailAddr, Command>>>()
        .unwrap();
    if let Customer::Closed = customer {
        refused.close_admission();
    }
    let root = app
        .launch(
            Machine::bounded(
                Account::default(),
                Phase::Closed,
                receive,
                InputLimit::new(1, refused.recipient()),
            )
            .stop_on_shutdown(),
        )
        .await
        .unwrap();
    let target = root.established_recipient();
    let originals: [Box<[u64]>; 4] = [
        Box::from([23_u64]),
        Box::from([29_u64]),
        Box::from([31_u64]),
        Box::from([37_u64]),
    ];
    let expected = originals
        .each_ref()
        .map(|amounts| (amounts[0], amounts.as_ptr()));
    let first = app.external::<MessageProtocol<MailAddr, Never>>().unwrap();
    let second = app.external::<MessageProtocol<MailAddr, Never>>().unwrap();
    let origins = [first.address(), second.address()];
    assert_ne!(origins[0], origins[1]);
    for (sender, amounts) in [&first, &second, &first, &second]
        .into_iter()
        .zip(originals)
    {
        within(sender.send(&target, Command::Deposit(amounts)))
            .await
            .unwrap();
    }
    within(first.send(&target, Command::Stop)).await.unwrap();
    let termination = within(root.termination()).await;
    assert_eq!(termination, Ok(Exit::Normal));
    let report = retired(app).await;
    let [machine] = report.actors() else {
        panic!("the launched machine is the application's only actor");
    };
    assert_eq!(machine.address(), root.address());
    assert_eq!(
        machine.retirement().retirement(),
        RetirementAssessment::Established
    );
    // Eight sink slots hold all three refusals without receiving earlier.
    refused.close_admission();
    let mut delivered = Vec::new();
    while let Some(input) = refused.receive().await {
        delivered.push(input);
    }
    match customer {
        Customer::Closed => {
            assert_eq!(
                machine.retirement().failures(),
                ActorFailureAssessment::FailuresFound
            );
            assert!(delivered.is_empty());
        }
        Customer::Open => {
            assert_eq!(
                machine.retirement().failures(),
                ActorFailureAssessment::NoFailuresFound
            );
            // The first original deposit stays held; every later one is refused whole.
            assert_eq!(delivered.len(), 3);
            for ((input, (number, pointer)), sender) in delivered
                .into_iter()
                .zip(expected.into_iter().skip(1))
                .zip([origins[1], origins[0], origins[1]])
            {
                assert_eq!(input.from, root.address());
                assert_eq!(input.message.from, sender);
                let Command::Deposit(amounts) = input.message.message else {
                    panic!("each refusal contains an original deposit");
                };
                assert_eq!(amounts.as_ref(), &[number]);
                assert_eq!(amounts.as_ptr(), pointer);
            }
        }
    }
}

#[test]
fn zero_slots_returns_original_actions_after_the_callback_mutation() {
    let refused =
        Recipient::<MessageProtocol<MailAddr, User<MailAddr, Command>>>::global(MailAddr(101));
    let mut account = Machine::bounded(
        Account::default(),
        Phase::Closed,
        receive,
        InputLimit::new(0, refused),
    );
    let initial = initialize(&mut account).unwrap();
    assert!(initial.sends.is_empty());
    assert!(initial.creates.is_empty());
    assert_eq!(initial.become_, Step::Continue);
    let amounts: Box<[u64]> = Box::from([103_u64]);
    let original = amounts.as_ptr();
    let actions = delegate_transition(
        &mut account,
        User::new(MailAddr(107), Command::Deposit(amounts)),
    )
    .unwrap();
    let mut sends = actions.sends;
    let delivery = sends
        .pop()
        .expect("zero slots returns one complete original");
    assert!(sends.is_empty());
    assert_eq!(delivery.to, refused);
    assert_eq!(delivery.message.from, MailAddr(107));
    let Command::Deposit(amounts) = delivery.message.message else {
        panic!("the refusal contains the original deposit");
    };
    assert_eq!(amounts.as_ptr(), original);
    assert_eq!(amounts.as_ref(), &[103]);
    assert!(actions.creates.is_empty());
    assert_eq!(actions.become_, Step::Continue);
    assert_eq!(account.state().attempts, 1);
    assert_eq!(account.held(), 0);
}

#[test]
#[allow(
    clippy::cognitive_complexity,
    reason = "keep the complete test scenario and its assertions together"
)]
fn admitted_replay_keeps_its_slot_without_a_new_capacity_refusal() {
    let refused =
        Recipient::<MessageProtocol<MailAddr, User<MailAddr, Command>>>::global(MailAddr(109));
    let mut account = Machine::bounded(
        Account::default(),
        Phase::Closed,
        receive,
        InputLimit::new(1, refused),
    );
    let initialized = initialize(&mut account).unwrap();
    assert!(initialized.sends.is_empty());
    assert!(initialized.creates.is_empty());
    assert_eq!(initialized.become_, Step::Continue);
    let amounts: Box<[u64]> = Box::from([113_u64]);
    let original = amounts.as_ptr();
    let deferred = delegate_transition(
        &mut account,
        User::new(MailAddr(127), Command::Hold(amounts)),
    )
    .unwrap();
    assert!(deferred.sends.is_empty());
    assert!(deferred.creates.is_empty());
    assert_eq!(deferred.become_, Step::Continue);
    let replayed =
        delegate_transition(&mut account, User::new(MailAddr(131), Command::Open)).unwrap();
    assert!(replayed.sends.is_empty());
    assert!(replayed.creates.is_empty());
    assert_eq!(replayed.become_, Step::Continue);
    assert_eq!(account.held(), 1);
    assert_eq!(account.state().attempts, 2);
    let mut originals = account.take();
    let held = originals.pop_front().unwrap();
    assert!(originals.is_empty());
    assert_eq!(held.from, MailAddr(127));
    let Command::Hold(amounts) = held.message else {
        panic!("replay preserves the admitted original");
    };
    assert_eq!(amounts.as_ptr(), original);
    assert_eq!(amounts.as_ref(), &[113]);
}

#[test]
fn exact_equal_phase_designations_preserve_complete_actions_without_replay() {
    let mut account =
        Machine::<MailAddr, _, _, _, _>::new(Account::default(), Phase::Closed, receive);
    let initialized = initialize(&mut account).unwrap();
    continuing(&initialized);
    let held = delegate_transition(
        &mut account,
        User::new(MailAddr(137), Command::Hold(Box::from([139_u64]))),
    )
    .unwrap();
    continuing(&held);
    let revision =
        delegate_transition(&mut account, User::new(MailAddr(149), Command::Revise(2))).unwrap();
    continuing(&revision);
    let replayed =
        delegate_transition(&mut account, User::new(MailAddr(151), Command::Open)).unwrap();
    continuing(&replayed);
    let Phase::Open(revision) = account.phase() else {
        panic!("replay designates the open phase");
    };
    assert_eq!(revision, 2);
    assert_eq!(account.state().attempts, 3);
    assert_eq!(account.held(), 1);
    let direct =
        delegate_transition(&mut account, User::new(MailAddr(157), Command::Revise(3))).unwrap();
    continuing(&direct);
    let Phase::Open(revision) = account.phase() else {
        panic!("direct designation preserves its exact phase");
    };
    assert_eq!(revision, 3);
    assert_eq!(account.state().attempts, 3);
    assert_eq!(account.held(), 1);
}
