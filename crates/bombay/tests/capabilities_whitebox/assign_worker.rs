use core::convert::Infallible;
use core::time::Duration;
use std::sync::Arc;
use std::time::Instant;

use behavior::{
    Actions, EstablishedDelivery, ExactDeliveryReason, Here, InterpretItem, ItemSettlement,
    MessageProtocol, Never, User,
};
use behavior_actors::composition::replies::ExactReplies;
use behavior_actors::diagnostic::DiagnosticDisposition;
use behavior_actors::lifecycle::ActorDrainPolicy;
use behavior_actors::pool::queue::{self, FifoCommand, FifoOutcome, FifoPool};
use behavior_actors::pool::{
    Admission, AssignWorker, Assignment, BacklogCapacity, FailOnInterruption, PoolFailureReaction,
    PoolRecovery, SubmissionId, pool_worker,
};
use behavior_actors::worker::{ImmediateStartup, OrderedRoles, StartupLimit, WorkerSubmission};
use communication::{Config, Mailbox, mailbox_channel};
use tokio::sync::oneshot;

use crate::MailboxCapacity;
use crate::address::{ApplicationAddresses, MailAddr};
use crate::capabilities::children::{ChildBindings, ChildBindingsIn, NoChildBindings};
use crate::capabilities::{
    ActionInterpreter, ApplicationCapabilities, ApplicationCapabilityInputs,
};
use crate::interface::ActorInterface;
use crate::launch::spawn_root_with;
use crate::local::observation::TerminationObservations;
use crate::local::reports::LocalTerminalReports;
use crate::local::timers::LocalTimers;
use crate::topology::{AppSpaces, Hosts};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SingleRole {
    Primary,
}

struct CaptureAssignmentWorker {
    captured: Option<oneshot::Sender<Assignment<u64>>>,
}

#[pool_worker(addr = MailAddr, result = u64)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the pool-worker contract is a fallible Behavior fold"
)]
impl CaptureAssignmentWorker {
    fn transition(&mut self, assignment: Assignment<u64>) -> WorkerActed<Self> {
        let sender = self
            .captured
            .take()
            .expect("capture worker handles exactly one assignment");
        sender
            .send(assignment)
            .unwrap_or_else(|_| panic!("test awaits the minted assignment"));
        Ok(Actions::stop())
    }
}

type WorkerProtocol = MessageProtocol<MailAddr, Assignment<u64>>;
type PoolOutcomes = MessageProtocol<MailAddr, FifoOutcome<SingleRole, u64, u64>>;
type CapturePool = FifoPool<
    SingleRole,
    CaptureAssignmentWorker,
    ImmediateStartup,
    Never,
    Infallible,
    u64,
    u64,
    ExactReplies,
    FailOnInterruption,
>;

async fn mint_real_assignment(
    allocations: &ApplicationAddresses,
    mailbox_capacity: MailboxCapacity,
    payload: u64,
) -> Assignment<u64> {
    let (capture_tx, capture_rx) = oneshot::channel();
    let mut capture_slot = Some(capture_tx);
    let pool: CapturePool = queue::new(
        move |_: &SingleRole| {
            WorkerSubmission::immediate(CaptureAssignmentWorker {
                captured: capture_slot.take(),
            })
        },
        OrderedRoles::new(SingleRole::Primary, []).expect("single role"),
        queue::Config {
            startup: StartupLimit::new(1).expect("one activation"),
            recovery: PoolRecovery::temporary(PoolFailureReaction::RetireRole),
            backlog: BacklogCapacity::new(2),
            dwell: None,
            interruption: FailOnInterruption,
            shutdown: ActorDrainPolicy::WaitForActorGraph,
            diagnostics: DiagnosticDisposition::terminate(),
        },
    )
    .build()
    .unwrap_or_else(|_| panic!("capture pool builds"));

    let spaces = Arc::new(AppSpaces::default());
    let pool_address = allocations.allocate().expect("pool address");
    let root_spaces = Arc::clone(&spaces);
    let root_allocations = allocations.clone();
    let root = spawn_root_with(
        Hosts::space(spaces.as_ref()),
        Config::new(mailbox_capacity.get()),
        pool_address,
        pool,
        move |control, terminal_reports, timers, observations| {
            let bindings = <ChildBindings<CapturePool> as ChildBindingsIn<
                CapturePool,
                AppSpaces,
            >>::new_in(root_spaces.as_ref());
            ActionInterpreter::new(
                ApplicationCapabilities::<CapturePool, _, _, _>::new_with_bindings(
                    ApplicationCapabilityInputs {
                        address: pool_address,
                        actor_spaces: root_spaces,
                        allocations: root_allocations,
                        mailbox_capacity,
                        control,
                        timers,
                        observations,
                        terminal_reports,
                    },
                    bindings,
                ),
            )
        },
    )
    .await
    .unwrap_or_else(|_| panic!("capture pool spawns"));

    let interface = ActorInterface::new((), allocations.clone(), mailbox_capacity);
    let customer = interface
        .external::<PoolOutcomes>()
        .expect("customer endpoint");
    let pool_recipient = root.actor.established_recipient();
    customer
        .send(
            &pool_recipient,
            FifoCommand::submit(
                SubmissionId::new(1),
                payload,
                customer.recipient(),
                Admission::at(Instant::now()),
            ),
        )
        .await
        .expect("submit job to mint genuine Assignment");
    let assignment = tokio::time::timeout(Duration::from_secs(5), capture_rx)
        .await
        .expect("worker captures Assignment<u64> within timeout")
        .expect("worker captured Assignment<u64>");
    let _retired = tokio::time::timeout(Duration::from_secs(5), root.task.retire())
        .await
        .expect("capture pool retires within timeout");
    assignment
}

#[tokio::test]
async fn assign_worker_against_closed_recipient_rejects_with_exact_closed_reason() {
    let allocations = ApplicationAddresses::new();
    let mailbox_capacity = MailboxCapacity::default();
    let assignment = mint_real_assignment(&allocations, mailbox_capacity, 42_u64).await;

    let interface = ActorInterface::new((), allocations.clone(), mailbox_capacity);
    let closed_worker = interface
        .external::<WorkerProtocol>()
        .expect("worker endpoint");
    let closed_recipient = closed_worker.recipient();
    closed_worker.close_admission();
    drop(closed_worker);

    let Mailbox {
        control,
        owner: _owner,
        actor_ref: _mailbox,
        consumer: _receiver,
    } = mailbox_channel::<User<MailAddr, Assignment<u64>>, User<MailAddr, Never>>(Config::new(2));
    let (reports, _report_received) = oneshot::channel();
    let mut capabilities =
        ApplicationCapabilities::<CaptureAssignmentWorker, ()>::new_with_bindings(
            ApplicationCapabilityInputs {
                address: MailAddr(901),
                actor_spaces: Arc::new(()),
                allocations,
                mailbox_capacity,
                control,
                timers: LocalTimers::new(),
                observations: TerminationObservations::new(),
                terminal_reports: LocalTerminalReports::new(reports),
            },
            NoChildBindings,
        );

    let mut input = Some(EstablishedDelivery::new(closed_recipient, assignment));
    let mut received = None;
    <ApplicationCapabilities<CaptureAssignmentWorker, ()> as InterpretItem<
        AssignWorker<WorkerProtocol, u64>,
        <CaptureAssignmentWorker as behavior::Behavior>::Event,
        Here,
    >>::interpret_item(&mut capabilities, &mut input, &mut received)
    .await;

    assert!(input.is_none(), "interpreted input must be consumed");
    let Some(ItemSettlement::Rejected { item, reason }) = received else {
        panic!("AssignWorker against a closed worker endpoint must reject deterministically");
    };
    assert_eq!(reason, ExactDeliveryReason::ClosedRecipient);
    assert_eq!(*item.message.payload(), 42_u64);
}
