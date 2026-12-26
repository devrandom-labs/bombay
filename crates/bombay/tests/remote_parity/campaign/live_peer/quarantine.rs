//! Live C-06 children (`#486` Step 3f). The orchestrator seeds the host's `FjallStore` directory
//! before the first host starts. The host answers each direct credit with a typed [`LedgerReply`],
//! because a failed dispatch is dropped unanswered and the caller would read a quarantine as
//! `Uncertain`.

use core::num::NonZeroU64;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use bombay_durable_drivers::fjall::FjallStore;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as DispatchGate;

use crate::durable::StoreConfig;
use crate::ports::identity::OperationPermission;
use crate::ports::reminder::PersistentTimestamp;
use crate::prelude::Hosted;
use crate::remote::{
    CallOutput, DispatchError, InboundCall, OperationMutability, RemoteActor, RemoteProtocol,
    RemoteRef,
};
use crate::remote_adapter::mesh::node_key;
use crate::remote_adapter::{MeshIdentity, actor_key};
use crate::{ActorRef, App, LocalCallError, LocalClient, RegisteredActor};

use super::super::super::peer::{
    CALLER_AID, HOST_AID, ParityCallerIdentity, parity_deployment, parse_aid, spawn_stdin_lines,
};
use super::super::durable_evidence::{DirectCredit, StoppedCredit};
use super::super::durable_ledger::{CampaignCodec, CodecRelease, RecipientLedger};
use super::super::durable_sim::{LedgerReply, RECIPIENT_FAMILY, ledger_namespace};
use super::super::law::{WakeSubject, classify_remote_call};
use super::super::wake_subjects::{SubjectEntity, credit_subject, drain_subject, subject_id};
use super::ledger::{
    LedgerHostLaunch, call_timeout, caller_identity, open_store, recording_identity, warm_route,
};
use super::{
    CallBudget, CampaignLine, DirectSettlement, HostApply, LiveCallerCommand, LiveHostCommand,
    QuarantinedCredit, drain_observed, emit, emit_peer_ready, next_command,
};

/// A C-06 host generation, the seeded store that it opens and the codec release that it deploys.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(in super::super) struct SubjectHostLaunch {
    pub(in super::super) ledger: LedgerHostLaunch,
    pub(in super::super) codec: CodecRelease,
}

/// Caller-side protocol of the host's [`HostedDirectLedger`], which serves both methods itself.
#[derive(Clone, Debug, Default)]
struct DirectLedger {
    total: u64,
}

#[bombay::actor(remote)]
impl DirectLedger {
    /// A warm-up read, which the host answers without a ledger.
    fn warm(&self) {}

    fn credit(&mut self, direct: DirectCredit) -> LedgerReply {
        self.total = self
            .total
            .checked_add(direct.credit.by)
            .expect("campaign credits fit in u64");
        LedgerReply::Applied(self.total)
    }
}

/// What a remote dispatch needs. A dispatch holds `gate` from its command to its record, so a
/// report taken under the gate misses no credit that already began.
struct SubjectHost {
    corrupt: SubjectEntity<FjallStore>,
    future: SubjectEntity<FjallStore>,
    observed: Arc<Mutex<Vec<CampaignLine>>>,
    gate: DispatchGate<()>,
}

/// Set once before the host reports ready: a remote dispatch cannot reach the store any other way.
static SUBJECT_HOST: OnceLock<SubjectHost> = OnceLock::new();

impl SubjectHost {
    const fn entity(&self, subject: WakeSubject) -> &SubjectEntity<FjallStore> {
        match subject {
            WakeSubject::CorruptRecovered => &self.corrupt,
            WakeSubject::FutureSchemaQuarantined => &self.future,
        }
    }

    /// Record how the credit ended before the caller can read it.
    async fn credit(&self, direct: DirectCredit) -> Result<LedgerReply, DispatchError> {
        let DirectCredit { credit, subject } = direct;
        let _dispatching = self.gate.lock().await;
        let reply = match credit_subject(self.entity(subject), credit).await {
            Ok(reply) => reply,
            Err(error) => {
                self.record(CampaignLine::CreditStopped(StoppedCredit {
                    direct,
                    error: format!("{error:?}"),
                }));
                return Err(DispatchError::Local(LocalCallError::Unanswered));
            }
        };
        self.record(match reply {
            LedgerReply::Applied(value) => CampaignLine::Applied(HostApply {
                call: credit.call,
                value,
            }),
            LedgerReply::Quarantined(cause) => CampaignLine::Quarantined(QuarantinedCredit {
                call: credit.call,
                subject,
                cause,
            }),
            LedgerReply::Settled(_) => panic!("a credit does not read, got {reply:?}"),
        });
        Ok(reply)
    }

    fn record(&self, line: CampaignLine) {
        self.observed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }
}

/// Runs each credit on a persisted ledger, which a store command does outside any `Behavior`.
struct HostedDirectLedger(DirectLedger);

impl RegisteredActor for HostedDirectLedger {
    type Behavior = <DirectLedger as RegisteredActor>::Behavior;
    type Client = LocalClient<Self>;

    fn into_behavior(self) -> Self::Behavior {
        self.0.into_behavior()
    }
}

impl RemoteProtocol for HostedDirectLedger {
    const PROTOCOL: &'static str = <DirectLedger as RemoteProtocol>::PROTOCOL;
    const SCHEMA_VERSION: NonZeroU64 = <DirectLedger as RemoteProtocol>::SCHEMA_VERSION;
    type RemoteClient<Id: MeshIdentity> = <DirectLedger as RemoteProtocol>::RemoteClient<Id>;

    fn operation_permission(method: &str) -> Option<OperationPermission> {
        <DirectLedger as RemoteProtocol>::operation_permission(method)
    }

    fn operation_mutability(method: &str) -> Option<OperationMutability> {
        <DirectLedger as RemoteProtocol>::operation_mutability(method)
    }
}

impl RemoteActor for HostedDirectLedger {
    async fn dispatch(
        _actor: &ActorRef<Self>,
        call: InboundCall,
    ) -> Result<CallOutput, DispatchError> {
        let host = SUBJECT_HOST.get().ok_or(LocalCallError::Closed)?;
        match call.method() {
            "warm" => CallOutput::encode(&()).map_err(DispatchError::Output),
            "credit" => {
                let (direct,): (DirectCredit,) =
                    call.arguments().map_err(DispatchError::Arguments)?;
                CallOutput::encode(&host.credit(direct).await?).map_err(DispatchError::Output)
            }
            other => Err(DispatchError::UnknownMethod(other.into())),
        }
    }
}

/// The routes the C-06 host declares: its direct ledger and its discovery pull.
#[must_use]
pub(in super::super) fn subject_host_routes() -> Vec<String> {
    let deployment = parity_deployment();
    let host = parse_aid(HOST_AID);
    vec![
        String::from(
            actor_key(
                &deployment,
                &host,
                <DirectLedger as RemoteProtocol>::PROTOCOL,
            )
            .expect("valid direct ledger route"),
        ),
        String::from(node_key(&deployment, &host).expect("valid C-06 host discovery route")),
    ]
}

pub(super) async fn run_host(addr: &str, certs: &Path, launch: &SubjectHostLaunch) {
    let LedgerHostLaunch { generation, store } = &launch.ledger;
    let observed = Arc::new(Mutex::new(Vec::new()));
    let codec = CampaignCodec::new(launch.codec);
    let app = App::new()
        .store(StoreConfig::new(open_store(store)).codec(codec))
        .test_identity(recording_identity(addr, certs, *generation, &observed))
        .actor(RecipientLedger.namespace(ledger_namespace(
            parity_deployment(),
            RECIPIENT_FAMILY,
            &parse_aid(HOST_AID),
        )))
        .actor(HostedDirectLedger(DirectLedger::default()).expose())
        .start()
        .await
        .expect("the C-06 host starts");
    let ledger = |subject| app.entity::<RecipientLedger, _>(subject_id(subject));
    let host = SUBJECT_HOST.get_or_init(|| SubjectHost {
        corrupt: ledger(WakeSubject::CorruptRecovered),
        future: ledger(WakeSubject::FutureSchemaQuarantined),
        observed: Arc::clone(&observed),
        gate: DispatchGate::new(()),
    });
    emit_peer_ready(app.remote_runtime_id(), HOST_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveHostCommand>(&mut lines).await {
        match command {
            LiveHostCommand::Report => {
                let _settled = host.gate.lock().await;
                drain_observed(&observed);
                emit(&CampaignLine::Synced);
            }
            LiveHostCommand::DrainReminders { subject, now_ms } => {
                let drain = drain_subject(
                    ledger(subject),
                    app.reminders_for::<RecipientLedger, _>(),
                    subject,
                    PersistentTimestamp::from_unix_millis(now_ms),
                )
                .await;
                emit(&CampaignLine::RemindersDrained(drain));
            }
            other @ (LiveHostCommand::Revoke
            | LiveHostCommand::RestoreGrant
            | LiveHostCommand::SaturateMailbox(_)
            | LiveHostCommand::ReleaseGate
            | LiveHostCommand::Shutdown
            | LiveHostCommand::SetSchemaVersion(_)
            | LiveHostCommand::ReportLedger
            | LiveHostCommand::RepublishDiscovery) => {
                panic!("the C-06 host does not serve {other:?}")
            }
        }
    }
}

fn within(
    ledger: &RemoteRef<DirectLedger, ParityCallerIdentity>,
    budget: CallBudget,
) -> RemoteRef<DirectLedger, ParityCallerIdentity> {
    ledger.clone().with_timeout(call_timeout(budget))
}

pub(super) async fn run_caller(addr: &str, certs: &Path) {
    let app = App::new()
        .test_identity(caller_identity(addr, certs))
        .start()
        .await
        .expect("the C-06 caller starts");
    let ledger = app.remote::<DirectLedger>(parse_aid(HOST_AID));
    emit_peer_ready(app.remote_runtime_id(), CALLER_AID);
    let mut lines = spawn_stdin_lines();
    while let Some(command) = next_command::<LiveCallerCommand>(&mut lines).await {
        match command {
            LiveCallerCommand::CallDirect { direct, budget } => {
                let reply = within(&ledger, budget)
                    .credit(direct)
                    .await
                    .map_err(|error| classify_remote_call(Err(error)));
                emit(&CampaignLine::DirectSettled(DirectSettlement {
                    call: direct.credit.call,
                    reply,
                }));
            }
            LiveCallerCommand::WarmRoute { .. } => {
                let read = async || {
                    within(&ledger, CallBudget::Campaign)
                        .warm()
                        .await
                        .map_err(|error| classify_remote_call(Err(error)))
                };
                emit(&warm_route(read).await);
            }
            other @ (LiveCallerCommand::Call(_)
            | LiveCallerCommand::CallBatch(_)
            | LiveCallerCommand::CommitDurable(_)
            | LiveCallerCommand::DrainOutbox { .. }
            | LiveCallerCommand::ReadSettled { .. }) => {
                panic!("the C-06 caller does not serve {other:?}")
            }
        }
    }
}
