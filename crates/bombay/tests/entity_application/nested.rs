use crate::application_support::{retired_clean, within};
use bombay::behavior::{
    Actions, BehaviorActed, CreateChild, CreationSequence, Creations, MessageProtocol, Never,
};
use bombay::entity::{
    ActivationId, AdmissionFailure, DirectoryConfig, DrainFailure, EntityActivationError,
    EntityCapacity, EntityDefinition, EntityId, EntityShutdown, Passivation, Refusal,
};
use bombay::prelude::*;
use bombay::{ActorFailureAssessment, ActorRetirementReport, LaunchPhase, RetirementAssessment};
use core::mem::take;
use core::num::NonZeroUsize;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::sync::Semaphore;
use tokio::task::JoinError;

struct Root;
#[bombay::actor(message = Never)]
impl Root {}

#[derive(Debug, PartialEq)]
enum TreeRefusal {
    Initialization,
}
enum TreeStartup {
    Ready,
    Refuse,
}

/// The original payload allocation and received commands of one destroyed actor.
struct Felled {
    payload: Box<[u8]>,
    commands: Vec<u64>,
}

/// The state every level of the tree owns and surrenders when destroyed.
struct Timber {
    payload: Box<[u8]>,
    commands: Vec<u64>,
    felled: Arc<Mutex<Vec<Felled>>>,
}

impl Drop for Timber {
    fn drop(&mut self) {
        self.felled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Felled {
                payload: take(&mut self.payload),
                commands: take(&mut self.commands),
            });
    }
}

struct Leaf {
    timber: Timber,
}

#[bombay::actor]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor transition owns a typed Actions success or error carrier"
)]
impl Leaf {
    fn receive(&mut self, command: u64) -> BehaviorActed<Self> {
        self.timber.commands.push(command);
        Ok(Actions::cont())
    }
}

struct Branch {
    timber: Timber,
    next: Option<Leaf>,
}

#[bombay::actor(
    births = { next: StopOnShutdown<Leaf> },
    creation_settlements = retain_for_retirement,
)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor transition owns a typed Actions success or error carrier"
)]
impl Branch {
    fn init(&mut self) -> BehaviorActed<Self> {
        let Some(next) = self.next.take() else {
            return Ok(Actions::cont());
        };
        let mut sequence = CreationSequence::new();
        let id = sequence.issue().expect("one fresh child request");
        Ok(Actions::create(Creations::one(CreateChild::birth(
            id,
            next.stop_on_shutdown(),
        ))))
    }
    fn receive(&mut self, command: u64) -> BehaviorActed<Self> {
        self.timber.commands.push(command);
        Ok(Actions::cont())
    }
}

struct Tree {
    startup: TreeStartup,
    timber: Timber,
    next: Option<Branch>,
}

#[bombay::actor(
    error = TreeRefusal,
    births = { next: StopOnShutdown<Branch> },
    creation_settlements = retain_for_retirement,
)]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the actor transition owns a typed Actions success or error carrier"
)]
impl Tree {
    fn init(&mut self) -> BehaviorActed<Self> {
        match self.startup {
            TreeStartup::Refuse => Err(TreeRefusal::Initialization),
            TreeStartup::Ready => {
                let Some(next) = self.next.take() else {
                    return Ok(Actions::cont());
                };
                let mut sequence = CreationSequence::new();
                let id = sequence.issue().expect("one fresh child request");
                Ok(Actions::create(Creations::one(CreateChild::birth(
                    id,
                    next.stop_on_shutdown(),
                ))))
            }
        }
    }
    fn receive(&mut self, command: u64) -> BehaviorActed<Self> {
        self.timber.commands.push(command);
        Ok(Actions::cont())
    }
}

type TreeActivationFailure = EntityActivationError<u64, <Trees as EntityDefinition>::Behavior>;

struct RefusedTree {
    id: EntityId<u64>,
    failure: TreeActivationFailure,
}

struct JoinedTree {
    id: EntityId<u64>,
    joined: Result<(), JoinError>,
    report: ActorRetirementReport,
}

struct Trees {
    roots: Mutex<BTreeMap<u64, Tree>>,
    retirements: Arc<Mutex<Vec<JoinedTree>>>,
    failures: Arc<Mutex<Vec<RefusedTree>>>,
    refusals: Arc<Mutex<Vec<AdmissionFailure<u64>>>>,
    drains: Arc<Mutex<Vec<DrainFailure>>>,
    retired: Arc<Semaphore>,
}
impl EntityDefinition for Trees {
    type Id = u64;
    type Behavior = StopOnShutdown<Tree>;
    type HydrationError = u64;
    #[expect(
        clippy::unused_async_trait_impl,
        reason = "transfer the exact pre-owned tree only when hydration is polled"
    )]
    async fn hydrate(&self, id: EntityId<u64>) -> Result<Self::Behavior, u64> {
        self.roots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(id.get())
            .map(ActorExt::stop_on_shutdown)
            .ok_or(*id.get())
    }
    fn activation_failed(
        &self,
        id: EntityId<u64>,
        _: ActivationId,
        failure: TreeActivationFailure,
    ) {
        self.failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(RefusedTree { id, failure });
    }
    fn admission_refused(&self, _: EntityId<u64>, failure: AdmissionFailure<u64>) {
        self.refusals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(failure);
    }
    fn forced_retirement(&self, _: &EntityId<u64>, _: ActivationId, failure: DrainFailure) {
        self.drains
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(failure);
    }
    fn retired(
        &self,
        id: &EntityId<u64>,
        _: ActivationId,
        joined: Result<(), JoinError>,
        report: ActorRetirementReport,
    ) {
        self.retirements
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(JoinedTree {
                id: *id,
                joined,
                report,
            });
        self.retired.add_permits(1);
    }
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one complete nested Entity journey observes every owned actor and independent failure"
)]
async fn nested_hydration_preserves_each_actor_and_original_launch_refusal() {
    let felled = Arc::new(Mutex::new(Vec::new()));
    let timber = |payload: Box<[u8]>| Timber {
        payload,
        commands: vec![],
        felled: Arc::clone(&felled),
    };
    let root_payload: Box<[u8]> = Box::from([11]);
    let root_pointer = root_payload.as_ptr();
    let refused_payload: Box<[u8]> = Box::from([13, 17]);
    let refused_pointer = refused_payload.as_ptr();
    let leaf_payload: Box<[u8]> = Box::from([3]);
    let leaf_pointer = leaf_payload.as_ptr();
    let branch_payload: Box<[u8]> = Box::from([5]);
    let branch_pointer = branch_payload.as_ptr();
    let leaf = Leaf {
        timber: timber(leaf_payload),
    };
    let branch = Branch {
        timber: timber(branch_payload),
        next: Some(leaf),
    };
    let accepted = Tree {
        startup: TreeStartup::Ready,
        timber: timber(root_payload),
        next: Some(branch),
    };
    let refused = Tree {
        startup: TreeStartup::Refuse,
        timber: timber(refused_payload),
        next: None,
    };
    let retirements = Arc::new(Mutex::new(Vec::new()));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let refusals = Arc::new(Mutex::new(Vec::new()));
    let drains = Arc::new(Mutex::new(Vec::new()));
    let retired = Arc::new(Semaphore::new(0));
    let definition = Trees {
        roots: Mutex::new(BTreeMap::from([(1, accepted), (2, refused)])),
        retirements: Arc::clone(&retirements),
        failures: Arc::clone(&failures),
        refusals: Arc::clone(&refusals),
        drains: Arc::clone(&drains),
        retired: Arc::clone(&retired),
    };
    let app = within(
        App::new()
            .actor(Root.stop_on_shutdown())
            .entity_family(
                definition,
                DirectoryConfig::default(),
                EntityCapacity::new(NonZeroUsize::new(1).unwrap(), NonZeroUsize::new(2).unwrap())
                    .expect("valid entity capacity"),
            )
            .start(),
    )
    .await
    .expect("the tree application starts");
    let trees = app.entities::<Trees, _>();
    let caller = app
        .external::<MessageProtocol<MailAddr, Never>>()
        .expect("the caller is established");

    caller
        .send(&trees.entity(1), 19)
        .await
        .expect("actual hydrated root accepts its command");
    let passivation = trees.passivate(&1);
    assert_eq!(passivation, Passivation::Begun);
    within(retired.acquire()).await.unwrap().forget();
    let rejected = caller.send(&trees.entity(2), 23).await;
    match rejected {
        Err(AdmissionFailure::Refused {
            command,
            reason: Refusal::Unavailable,
        }) => assert_eq!(command, 23),
        other => panic!("expected complete launch rejection, got {other:?}"),
    }

    let report = retired_clean(app).await;
    assert_eq!(report.actors().len(), 1);
    let [family] = report.families() else {
        panic!("the application retires exactly its one declared family");
    };
    let evidence = family
        .evidence::<Trees>()
        .expect("the family evidence is typed by its definition");
    assert!(evidence.disposal_failure().is_none());
    assert!(matches!(
        evidence.shutdown(),
        EntityShutdown::Settled { represented: 0, .. }
    ));
    assert_eq!(family.metrics().activations, 1);
    assert_eq!(family.metrics().launch_failures, 1);
    assert_eq!(family.metrics().residents, 0);
    assert!(
        refusals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );
    assert!(
        drains
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );

    let mut failures = failures.lock().unwrap_or_else(PoisonError::into_inner);
    let RefusedTree {
        id,
        failure:
            EntityActivationError::Launch {
                phase,
                retirement_report,
                termination_notification,
            },
    } = failures.pop().expect("original launch refusal")
    else {
        panic!("exact root refusal");
    };
    assert_eq!(id, EntityId::new(2));
    assert_eq!(phase, LaunchPhase::InitializationRejected);
    assert_eq!(
        retirement_report.retirement(),
        RetirementAssessment::Established
    );
    assert_eq!(
        retirement_report.failures(),
        ActorFailureAssessment::FailuresFound
    );
    assert!(termination_notification.is_ok());
    assert!(failures.is_empty());

    let mut retirements = retirements.lock().unwrap_or_else(PoisonError::into_inner);
    let JoinedTree { id, joined, report } =
        retirements.pop().expect("actual family tree retirement");
    assert_eq!(id, EntityId::new(1));
    assert!(joined.is_ok(), "the native root joins: {joined:?}");
    assert_eq!(report.retirement(), RetirementAssessment::Established);
    assert_eq!(report.failures(), ActorFailureAssessment::NoFailuresFound);
    assert!(retirements.is_empty());

    // The root, its born branch, the branch's born leaf and the refused tree
    // were each destroyed exactly once, still owning their original allocation.
    let felled = felled.lock().unwrap_or_else(PoisonError::into_inner);
    let by_payload: BTreeMap<&[u8], &Felled> =
        felled.iter().map(|tree| (&*tree.payload, tree)).collect();
    assert_eq!(felled.len(), 4);
    let expected: [(&[u8], *const u8, &[u64]); 4] = [
        (&[3], leaf_pointer, &[]),
        (&[5], branch_pointer, &[]),
        (&[11], root_pointer, &[19]),
        (&[13, 17], refused_pointer, &[]),
    ];
    assert_eq!(by_payload.len(), expected.len());
    for (payload, pointer, commands) in expected {
        let tree = by_payload
            .get(payload)
            .unwrap_or_else(|| panic!("the tree holding {payload:?} was destroyed"));
        assert_eq!(tree.payload.as_ptr(), pointer);
        assert_eq!(tree.commands, commands);
    }
}
